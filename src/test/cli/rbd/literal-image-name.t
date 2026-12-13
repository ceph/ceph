  $ rbd info --literal-image-name --image-id abc
  rbd: image name was not specified
  [22]

  $ rbd info --literal-image-name --image oh 'oh@snap'
  rbd: --literal-image-name cannot be used with --image
  [22]

  $ rbd --literal-image-name snap create 'oh@snap'
  rbd: snapshot name was not specified
  [22]

  $ rbd rm --literal-image-name 'oh@snap' other
  rbd: too many arguments
  [1]

  $ rbd rename --literal-image-name 'oh@snap' 'other@snap'
  rbd: destination snapshot name specified for a command that doesn't use it
  [22]

A switch before the command must not consume a command word in Bash completion.

  $ bash -s -- "$TESTDIR/../../../bash_completion/rbd" <<'BASH'
  > source "$1"
  > COMP_WORDS=(rbd --literal-image-name snap pur)
  > COMP_CWORD=3
  > _rbd
  > printf '%s\n' "${COMPREPLY[@]}"
  > BASH
  purge
