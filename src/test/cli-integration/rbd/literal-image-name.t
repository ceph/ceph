The literal image name and the legacy snapshot spec identify different objects.

  $ rbd namespace create rbd/literal-image-name
  $ rbd create -s 1 rbd/literal-image-name/oh
  $ rbd snap create rbd/literal-image-name/oh@snap --no-progress
  $ python3 - <<'PY'
  > import rados
  > import rbd
  > with rados.Rados(conffile="") as cluster:
  >     with cluster.open_ioctx("rbd") as ioctx:
  >         ioctx.set_namespace("literal-image-name")
  >         rbd.RBD().create(ioctx, "oh@snap", 2 * 1024 * 1024)
  >         rbd.RBD().create(ioctx, "@other", 2 * 1024 * 1024)
  > PY

Override the default pool so the explicit pool is required.

  $ rbd --rbd-default-pool=literal-image-name-unused info --pool rbd --namespace literal-image-name --literal-image-name 'oh@snap' | grep -o 'size [0-9] MiB'
  size 2 MiB
  $ rbd info rbd/literal-image-name/oh@snap | grep -o 'size [0-9] MiB'
  size 1 MiB
  $ rbd info --image rbd/literal-image-name/oh@snap | grep -o 'size [0-9] MiB'
  size 1 MiB

The snapshot name can be specified separately for an image with a literal name.

  $ rbd snap create --pool rbd --namespace literal-image-name --literal-image-name --snap child 'oh@snap' --no-progress
  $ rbd resize --pool rbd --namespace literal-image-name --literal-image-name --size 3 'oh@snap' --no-progress
  $ rbd info --pool rbd --namespace literal-image-name --literal-image-name 'oh@snap' | grep -o 'size [0-9] MiB'
  size 3 MiB
  $ rbd info --pool rbd --namespace literal-image-name --literal-image-name --snap child 'oh@snap' | grep -o 'size [0-9] MiB'
  size 2 MiB
  $ rbd snap rm --pool rbd --namespace literal-image-name --literal-image-name --snap child 'oh@snap' --no-progress

The next positional argument is still the destination of an image rename.

  $ rbd rename --pool rbd --namespace literal-image-name --literal-image-name '@other' rbd/literal-image-name/renamed
  $ rbd info rbd/literal-image-name/renamed | grep -o 'size [0-9] MiB'
  size 2 MiB

Removing the literal image leaves the legacy snapshot in place.

  $ rbd rm rbd/literal-image-name/renamed --no-progress
  $ rbd rm --pool rbd --namespace literal-image-name --literal-image-name 'oh@snap' --no-progress
  $ rbd ls rbd/literal-image-name
  oh
  $ rbd info rbd/literal-image-name/oh@snap | grep -o 'size [0-9] MiB'
  size 1 MiB

  $ rbd snap rm rbd/literal-image-name/oh@snap --no-progress
  $ rbd rm rbd/literal-image-name/oh --no-progress
  $ rbd namespace rm rbd/literal-image-name
