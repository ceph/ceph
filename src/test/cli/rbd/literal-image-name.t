  $ rbd info --image-name '' --image-id abc
  rbd: image name was not specified
  [22]

  $ rbd info --image-name 'oh@snap' --image-id abc
  rbd: trying to access image using both name and id\.\x20 (re)
  [22]

  $ rbd info --image-name 'oh@snap' --image oh
  rbd: --image-name cannot be used with --image
  [22]

  $ rbd --image-name 'oh@snap' snap create
  rbd: snapshot name was not specified
  [22]

  $ rbd rm --image-name 'oh@snap' other
  rbd: too many arguments
  [1]

Literal names are for existing images only.

  $ rbd create --size 1 --image-name 'oh@snap'
  rbd: unrecognised option '--image-name'
  [1]

  $ rbd create --size 1 --image 'oh@snap'
  rbd: snapshot name specified for a command that doesn't use it
  [22]

  $ rbd rename --image-name 'oh@snap' 'other@snap'
  rbd: destination snapshot name specified for a command that doesn't use it
  [22]

  $ rbd cp --image-name 'oh@snap' --dest 'other@snap'
  rbd: destination snapshot name specified for a command that doesn't use it
  [22]

Bash completion skips the image name before looking up the command.

  $ bash -s -- "$TESTDIR/../../../bash_completion/rbd" <<'BASH'
  > source "$1"
  > COMP_WORDS=(rbd --image-name 'oh@snap' snap pur)
  > COMP_CWORD=4
  > _rbd
  > printf '%s\n' "${COMPREPLY[@]}"
  > COMP_WORDS=(rbd info --image-n)
  > COMP_CWORD=2
  > _rbd
  > printf '%s\n' "${COMPREPLY[@]}"
  > BASH
  purge
  --image-name
