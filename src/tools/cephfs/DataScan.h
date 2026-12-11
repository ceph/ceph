// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#include <memory>
#include <set>

#include "include/frag.h"
#include "include/rados/librados.hpp"

#include "MDSUtility.h"
#include "ProgressTracker.h"

struct inode_backtrace_t;
class InodeStore;
class MDSTable;

class RecoveryDriver {
  protected:
    // If true, overwrite structures that generate decoding errors.
    bool force_corrupt;

    // If true, overwrite root objects during init_roots even if they
    // exist
    bool force_init;

  public:
    virtual int init(
        librados::Rados &rados,
	std::string &metadata_pool_name,
        const FSMap *fsmap,
        fs_cluster_id_t fscid) = 0;

    void set_force_corrupt(const bool val)
    {
      force_corrupt = val;
    }

    void set_force_init(const bool val)
    {
      force_init = val;
    }


    /**
     * Inject an inode + dentry parents into the metadata pool,
     * based on a backtrace recovered from the data pool
     */
    virtual int inject_with_backtrace(
        const inode_backtrace_t &bt,
        const InodeStore &dentry) = 0;

    /**
     * Inject an inode + dentry into the lost+found directory,
     * when all we know about a file is its inode.
     */
    virtual int inject_lost_and_found(
        inodeno_t ino,
        const InodeStore &dentry) = 0;

    /**
     * Create any missing roots (i.e. mydir, strays, root inode)
     */
    virtual int init_roots(
        int64_t data_pool_id) = 0;

    /**
     * Pre-injection check that all the roots are present in
     * the metadata pool.  Used to avoid parallel workers interfering
     * with one another, by cueing the user to go run 'init' on a
     * single node before running a parallel scan.
     *
     * @param result: set to true if roots are present, else set to false
     * @returns 0 on no unexpected errors, else error code.  Missing objects
     *          are not considered an unexpected error: check *result for
     *          this case.
     */
    virtual int check_roots(bool *result) = 0;

    /**
     * Make the fragment tree of the root directory agree with the
     * dirfrag objects of the root, and create a blank dirfrag for each
     * leaf of the tree that has no dirfrag object. If the inode object of
     * the root is missing or corrupt, print a message and return 0: the
     * repair of the other dirfrags does not need it.
     */
    virtual int repair_root_fragtree() = 0;

    /**
     * Examine the root directory before an injection: the inode object of
     * the root decodes, and each leaf of its fragment tree has a dirfrag
     * object with a readable fnode. Print a message on stderr for each
     * problem, with the command that repairs it. Do not change anything.
     *
     * @returns 0 if the root is ready for injections, -EINVAL if the inode
     *          object of the root is missing or corrupt, -EUCLEAN if a
     *          leaf of the fragment tree has no readable fnode, else the
     *          error of a read.
     */
    virtual int check_root_fragtree() = 0;

    /**
     * Helper to compose dnames for links to lost+found
     * inodes.
     */
    std::string lost_found_dname(inodeno_t ino)
    {
      char s[20];
      snprintf(s, sizeof(s), "%llx", (unsigned long long)ino);
      return std::string(s);
    }

    RecoveryDriver()
      : force_corrupt(false),
	force_init(false)
    {}

    virtual ~RecoveryDriver() {}
};

class LocalFileDriver : public RecoveryDriver
{ 
  protected:
    const std::string path;
    librados::IoCtx &data_io;

  int inject_data(
      const std::string &file_path,
      uint64_t size,
      uint32_t chunk_size,
      inodeno_t ino);
  public:

    LocalFileDriver(const std::string &path_, librados::IoCtx &data_io_)
      : RecoveryDriver(), path(path_), data_io(data_io_)
    {}

    // Implement RecoveryDriver interface
    int init(
        librados::Rados &rados,
	std::string &metadata_pool_name,
        const FSMap *fsmap,
        fs_cluster_id_t fscid) override;

    int inject_with_backtrace(
        const inode_backtrace_t &bt,
        const InodeStore &dentry) override;

    int inject_lost_and_found(
        inodeno_t ino,
        const InodeStore &dentry) override;

    int init_roots(int64_t data_pool_id) override;

    int check_roots(bool *result) override;

    int repair_root_fragtree() override;

    int check_root_fragtree() override;
};

/**
 * A class that knows how to work with objects in a CephFS
 * metadata pool.
 */
class MetadataTool
{
  protected:

  librados::IoCtx metadata_io;

  /**
   * Construct a synthetic InodeStore for a normal file
   */
  void build_file_dentry(
    inodeno_t ino, uint64_t file_size, time_t file_mtime,
    const file_layout_t &layout,
    InodeStore *out,
    std::string symlink);

  /**
   * Construct a synthetic InodeStore for a directory
   */
  void build_dir_dentry(
    inodeno_t ino,
    const frag_info_t &fragstat,
    const file_layout_t &layout,
    InodeStore *out);

  /**
   * Try and read an fnode from a dirfrag
   */
  int read_fnode(inodeno_t ino, frag_t frag,
                 fnode_t *fnode, uint64_t *read_version);

  /**
   * Try and read a dentry from a dirfrag
   */
  int read_dentry(inodeno_t parent_ino, frag_t frag,
		  const std::string &dname, InodeStore *inode, snapid_t *dnfirst=nullptr);

  /**
   * Read the inode object of a base inode: the root directory or an MDS
   * directory. A base inode has no parent dentry, so this object is the
   * only place that holds its fragment tree.
   *
   * @returns 0 on success, -ENOENT if the object does not exist, -EINVAL
   *          if the object is corrupt, else another error code.
   */
  int read_base_inode(inodeno_t ino, InodeStore *inode);

  /**
   * Read the fnode of a dirfrag.
   *
   * @param read_version output: the version of the object, or 0 if the
   *                     object does not exist
   * @returns 0 if the fnode is readable, -ENOENT if the object does not
   *          exist, -ENODATA if the object has no omap header (for
   *          example the dirfrag 0/0 after a split), -EINVAL if the
   *          fnode is corrupt, else another error code.
   */
  int probe_fnode(inodeno_t ino, frag_t frag, uint64_t *read_version);

  /**
   * Examine each leaf of a fragment tree of the root directory: the leaf
   * must have a dirfrag object with a readable fnode. Print a message on
   * stderr for each leaf that has no readable fnode, and then the command
   * that repairs the root directory. Do not change anything.
   *
   * @param tree the fragment tree in the inode object of the root
   * @param leaf_missing if not null, set to true if the object of a leaf
   *                     does not exist, else to false
   * @returns 0 if each leaf has a readable fnode, -EUCLEAN if a leaf has
   *          no readable fnode, else the error of a read. The read errors
   *          do not include -EUCLEAN.
   */
  int check_root_leaves(const fragtree_t &tree, bool *leaf_missing = nullptr);

  /**
   * Build the fragment tree of a base inode from the dirfrag objects of
   * the inode in the metadata pool. A dirfrag with a readable fnode is a
   * leaf. A dirfrag with a corrupt fnode (an omap header that does not
   * decode) is also a leaf, if no dirfrag below it has an fnode: its
   * dentries can be current. An object with no omap header, for example
   * the dirfrag 0/0 after a split, is not a leaf. The result is the
   * smallest fragment tree in which each of these dirfrags is a leaf. If
   * there is no such dirfrag, the result is the single leaf 0/0.
   *
   * @param tree output: the fragment tree
   * @param readable output: the dirfrags with a readable fnode
   * @param corrupt output: the leaves with a corrupt fnode
   * @returns 0 on success, else an error code
   */
  int build_fragtree_from_dirfrags(inodeno_t ino, fragtree_t *tree,
                                   std::set<frag_t> *readable,
                                   std::set<frag_t> *corrupt);
};

/**
 * A class that knows how to manipulate CephFS metadata pools
 */
class MetadataDriver : public RecoveryDriver, public MetadataTool
{
  protected:
    // The dirfrags of the root that an injection did not use, with a
    // message on stderr. Print the message one time for each dirfrag.
    std::set<frag_t> unusable_root_frags;

    // The inode of the root directory, after check_root_fragtree() or
    // repair_root_fragtree() found that each leaf of its fragment tree
    // has a readable fnode. get_frag_of() uses it, so that it does not
    // read the inode object for each entry of the root. The tools do not
    // change the fragment tree of the root after the check or the repair.
    std::unique_ptr<InodeStore> root_inode;

    /**
     * Create a .inode object, i.e. root or mydir
     */
    int inject_unlinked_inode(inodeno_t inono, int mode, int64_t data_pool_id);

    /**
     * Check for existence of .inode objects, before
     * trying to go ahead and inject metadata.
     */
    int root_exists(inodeno_t ino, bool *result);

    /**
     * Make sure that a dirfrag object exists with a readable fnode before
     * an injection into the dirfrag. Write a blank fnode if the object is
     * missing, or if its fnode is corrupt and force_corrupt is set.
     *
     * A dirfrag of the root directory is an exception: only "init" and
     * "scan_frags" create one (create_missing_leaves()), because the
     * fragment tree of the root in the inode object can be older than the
     * dirfrag objects. For a dirfrag of the root with no readable fnode,
     * print a message on stderr and return -ENOENT.
     */
    int find_or_create_dirfrag(
        inodeno_t ino,
        frag_t fragment,
        bool *created);

    /**
     * Write a blank fnode into a dirfrag object.
     *
     * @param read_version the version of the object when the caller read
     *                     it, or 0 if the object did not exist. The write
     *                     fails if another process changed the object.
     * @param created output: true if this call wrote the fnode
     */
    int write_blank_fnode(
        inodeno_t ino,
        frag_t fragment,
        uint64_t read_version,
        bool *created);

    /**
     * Create a blank dirfrag for each leaf of the fragment tree of a base
     * inode that has no readable fnode. Do not change a dirfrag with a
     * corrupt fnode unless force_corrupt is set. Examine each leaf before
     * the first write: if the function stops at a leaf, it writes nothing.
     *
     * @param force_cmd the command that overwrites a corrupt fnode, for
     *                  the message
     */
    int create_missing_leaves(inodeno_t ino, const fragtree_t &tree,
                              std::string_view force_cmd);


    /**
     * Work out which fragment of a directory should contain a named
     * dentry, recursing up the trace as necessary to retrieve
     * fragtrees.
     *
     * @param depth the number of recursive calls before this call. The
     *              recursion stops at a limit, because old backtraces can
     *              make a loop.
     */
    int get_frag_of(
        inodeno_t dirino,
        const std::string &dname,
        frag_t *result_ft,
        unsigned depth = 0);

  public:

    // Defined where InodeStore is a complete type
    ~MetadataDriver() override;

    // Implement RecoveryDriver interface
    int init(
        librados::Rados &rados,
	std::string &metadata_pool_name,
        const FSMap *fsmap,
        fs_cluster_id_t fscid) override;

    int inject_linkage(
        inodeno_t dir_ino, const std::string &dname,
        const frag_t fragment, const InodeStore &inode, snapid_t dnfirst=CEPH_NOSNAP);

    int inject_with_backtrace(
        const inode_backtrace_t &bt,
        const InodeStore &dentry) override;

    int inject_lost_and_found(
        inodeno_t ino,
        const InodeStore &dentry) override;

    int init_roots(int64_t data_pool_id) override;

    int check_roots(bool *result) override;

    int repair_root_fragtree() override;

    int check_root_fragtree() override;

    int load_table(MDSTable *table);
    int save_table(MDSTable *table);
};

class DataScan : public MDSUtility, public MetadataTool
{
private:
  librados::Rados rados;

  uint64_t get_pool_objects(const std::vector<librados::IoCtx*>& data_ios);
  uint64_t get_metadata_pool_objects(
      librados::IoCtx& metadata_io,
      bool worker_sliced = false);

protected:
  RecoveryDriver* driver;
  fs_cluster_id_t fscid;

  std::string get_progress_operation_name(std::string_view op_name) const;

  // IoCtx for data pool (where we scrape file backtraces from)
  librados::IoCtx data_io;
  // Remember the data pool ID for use in layouts
  int64_t data_pool_id;
  // IoCtxs for extra data pools
  std::vector<librados::IoCtx> extra_data_ios;

  uint32_t worker_n;
  uint32_t worker_m;

  std::string metadata_pool_name;
  std::vector<int64_t> data_pools;

  /**
     * Scan data pool for backtraces, and inject inodes to metadata pool
     */
  int scan_inodes();

  /**
     * Scan data pool for file sizes and mtimes
     */
  int scan_extents();

  /**
     * Scan metadata pool for 0th dirfrags to link orphaned
     * directory inodes.
     */
  int scan_frags();

  /**
     * Cleanup xattrs from data pool
     */
  int cleanup();

  /**
     * Check if an inode number is in the permitted ranges
     */
  bool valid_ino(inodeno_t ino) const;


  int scan_links();

  // Accept pools which are not in the FSMap
  bool force_pool;
  // Respond to decode errors by overwriting
  bool force_corrupt;
  // Overwrite root objects even if they exist
  bool force_init;
  // Only scan inodes without this scrub tag
  std::string filter_tag;
  // Interval to update progress
  ProgressTracker::duration progress_update_interval;

  /**
     * @param r set to error on valid key with invalid value
     * @return true if argument consumed, else false
     */
  bool parse_kwarg(
      const std::vector<const char*>& args,
      std::vector<const char*>::const_iterator& i,
      int* r);

  /**
     * @return true if argument consumed, else false
     */
  bool parse_arg(
      const std::vector<const char*>& arg,
      std::vector<const char*>::const_iterator& i);

  int probe_filter(librados::IoCtx& ioctx);

  /**
     * Apply a function to all objects in an ioctx's pool, optionally
     * restricted to only those objects with a 00000000 offset and
     * no tag matching DataScan::scrub_tag.
     */
  int forall_objects(
      librados::IoCtx& ioctx,
      bool untagged_only,
      std::function<int(std::string, uint64_t, uint64_t)> handler);

public:
  static void usage();
  int main(const std::vector<const char*>& args);

  DataScan() :
    driver(NULL),
    fscid(FS_CLUSTER_ID_NONE),
    data_pool_id(-1),
    worker_n(0),
    worker_m(1),
    force_pool(false),
    force_corrupt(false),
    force_init(false)
  {
  }

    ~DataScan() override
    {
      delete driver;
    }
};

