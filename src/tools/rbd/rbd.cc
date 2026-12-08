// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/rbd/librbd.h"
#include "tools/rbd/Shell.h"

int main(int argc, const char **argv)
{
  #ifdef _WIN32
  SetConsoleOutputCP(CP_UTF8);
  #endif
  // The rbd CLI is the local importer. Every subcommand that opens an image
  // during a file import (prepare, execute, commit, abort, status, compare)
  // runs in this process. Daemons that link librbd do not opt in.
  rbd_migration_allow_local_file_source(true);
  rbd::Shell shell;
  return shell.execute(argc, argv);
}
