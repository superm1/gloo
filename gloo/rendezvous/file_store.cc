/**
 * Copyright (c) 2017-present, Facebook, Inc.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "gloo/rendezvous/file_store.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <array>
#include <fstream>
#include <iostream>
#include <thread>

#ifndef _WIN32
#include <unistd.h>
#else
#include <io.h>
#endif

#include "gloo/common/error.h"
#include "gloo/common/logging.h"

namespace gloo {
namespace rendezvous {

FileStore::FileStore(const std::string& path) {
  basePath_ = realPath(path);
}

std::string FileStore::realPath(const std::string& path) {
#if defined(_MSC_VER)
  std::array<char, _MAX_PATH> buf;
  auto ret = _fullpath(buf.data(), path.c_str(), buf.size());
#else
  std::array<char, PATH_MAX> buf;
  auto ret = realpath(path.c_str(), buf.data());
#endif
  GLOO_ENFORCE_EQ(buf.data(), ret, "realpath: ", strerror(errno));
  return std::string(buf.data());
}

static std::string encodeName(const std::string& name) {
  // Hex-encode the key so that the mapping from key to file name is injective
  // and the result only contains characters that are safe in a file name.
  // std::hash must not be used here: it is not collision resistant, so two
  // distinct keys could map to the same file.
  static const char hexChars[] = "0123456789abcdef";
  std::string encoded;
  encoded.reserve(name.size() * 2);
  for (unsigned char c : name) {
    encoded.push_back(hexChars[c >> 4]);
    encoded.push_back(hexChars[c & 0x0f]);
  }
  return encoded;
}

std::string FileStore::tmpPath(const std::string& name) {
  return basePath_ + "/." + encodeName(name);
}

std::string FileStore::objectPath(const std::string& name) {
  return basePath_ + "/" + encodeName(name);
}

void FileStore::set(const std::string& key, const std::vector<char>& data) {
  auto path = objectPath(key);

  // Save file path
  keyFilePaths_.emplace_back(path);

#ifndef _WIN32
  // Write the payload to a uniquely named temporary file, then atomically
  // publish it to its final location with link(2). Writing to a temporary
  // file first ensures readers never observe a partially written object.
  // link(2) fails with EEXIST if the destination already exists, so the
  // existence check and the publish are a single atomic operation. This
  // closes the check-then-act race left open by an existence check followed
  // by rename(2), which would silently overwrite a pre-existing file.
  std::string tmp = basePath_ + "/.tmpXXXXXX";
  std::vector<char> tmpl(tmp.begin(), tmp.end());
  tmpl.push_back('\0');
  int fd = mkstemp(tmpl.data());
  GLOO_ENFORCE_NE(fd, -1, "mkstemp: ", strerror(errno));
  tmp.assign(tmpl.data());

  size_t written = 0;
  while (written < data.size()) {
    auto rv = write(fd, data.data() + written, data.size() - written);
    if (rv < 0) {
      auto err = errno;
      close(fd);
      unlink(tmp.c_str());
      GLOO_ENFORCE(false, "write: ", strerror(err));
    }
    written += static_cast<size_t>(rv);
  }
  close(fd);

  auto rv = link(tmp.c_str(), path.c_str());
  auto err = errno;
  unlink(tmp.c_str());
  if (rv != 0) {
    GLOO_ENFORCE(err != EEXIST, "File already exists: ", path);
    GLOO_ENFORCE_EQ(rv, 0, "link: ", strerror(err));
  }
#else
  auto tmp = tmpPath(key);

  {
    // Fail if the key already exists. On Windows this implementation is not
    // race free: link(2)/mkstemp(3) are unavailable, so fall back to an
    // existence check followed by rename.
    std::ifstream ifs(path.c_str());
    GLOO_ENFORCE(!ifs.is_open(), "File already exists: ", path);
  }

  {
    std::ofstream ofs(tmp.c_str(), std::ios::out | std::ios::trunc);
    GLOO_ENFORCE(
        ofs.is_open(),
        "File cannot be created: ",
        tmp,
        " (",
        ofs.rdstate(),
        ")");
    ofs.write(data.data(), data.size());
  }

  // Atomically move result to final location
  auto rv = rename(tmp.c_str(), path.c_str());
  GLOO_ENFORCE_EQ(rv, 0, "rename: ", strerror(errno));
#endif
}

std::vector<char> FileStore::get(const std::string& key) {
  auto path = objectPath(key);
  std::vector<char> result;

  // Block until key is set
  wait({key});

  std::ifstream ifs(path.c_str(), std::ios::in);
  if (!ifs) {
    GLOO_ENFORCE(
        false, "File cannot be opened: ", path, " (", ifs.rdstate(), ")");
  }
  ifs.seekg(0, std::ios::end);
  size_t n = ifs.tellg();
  GLOO_ENFORCE_GT(n, 0);
  result.resize(n);
  ifs.seekg(0);
  ifs.read(result.data(), n);
  return result;
}

bool FileStore::check(const std::vector<std::string>& keys) {
  std::vector<std::string> paths;
  for (const auto& key : keys) {
    paths.push_back(objectPath(key));
  }

  for (const auto& path : paths) {
    int fd = open(path.c_str(), O_RDONLY);
    if (fd == -1) {
      // Only deal with files that don't exist.
      // Anything else is a problem.
      GLOO_ENFORCE_EQ(errno, ENOENT);

      // One of the paths doesn't exist; return early
      return false;
    }

    close(fd);
  }

  return true;
}

void FileStore::wait(
    const std::vector<std::string>& keys,
    const std::chrono::milliseconds& timeout) {
  // Not using inotify because it doesn't work on many
  // shared filesystems (such as NFS).
  const auto start = std::chrono::steady_clock::now();
  while (!check(keys)) {
    const auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::steady_clock::now() - start);
    if (timeout != kNoTimeout && elapsed > timeout) {
      GLOO_THROW_IO_EXCEPTION(GLOO_ERROR_MSG(
          "Wait timeout for key(s): ", ::gloo::MakeString(keys)));
    }
    /* sleep override */
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
}

std::vector<std::string> FileStore::getAllKeyFilePaths() {
  return keyFilePaths_;
}

} // namespace rendezvous
} // namespace gloo
