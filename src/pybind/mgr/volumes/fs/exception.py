from errno import errorcode, EACCES, EIO, ENOTSUP
from sys import exc_info
from traceback import format_exception, format_stack


class VolumesError(Exception):
    '''
    Generic exception for CephFS volumes plugin.
    '''

    def __init__(self, error_code=None, errmsg=None, exception=None):
        assert error_code is not None or exception is not None, \
            'either error_code or exception must be passed'

        self.errno = error_code
        self.errmsg = errmsg

        self.exception = exception
        if self.exception:
            if isinstance(self.exception, VolumesError):
                self.errno = self.exception.errno
                self.errmsg = self.exception.errmsg
            # Exceptions like cephfs.Error and OSError have 2 args, ones like
            # UnicodeDecodeError have more than 2 args, and ones like TypeError
            # have arg[0] of non-int type.
            elif len(self.exception.args) >= 2 and \
                 type(self.exception.args[0]) == int:
                self.errno = self.exception.args[0]
                self.errmsg = self.exception.args[1]
            # exceptions like AssertionError and KeyError have only 1 or 0 arg
            else:
                if self.errno is None:
                    self.errno = EIO

                if str(self.exception):
                    self.errmsg = str(self.exception)
                else:
                    self.errmsg = self.exception.__class__.__name__

        self.errcode = 'UNKNOWN_ERROR'
        if self.errno:
            self.errcode = errorcode.get(abs(self.errno), 'UNKNOWN_ERROR')
        # since error numbers are always negative.
        if self.errno > 0:
            self.errno = -self.errno

        # full tracebacks are to be logged at debug level when an exception is
        # left unhandled beyond bounds of volumes plugin. format_exc() won't
        # log full traceback.
        self.traceback = 'Traceback -\n' + ''.join(format_stack())
        cause = self.exception or exc_info()[1]
        if cause is not None:
            self.traceback += 'Caused by -\n' + ''.join(format_exception(
                type(cause), cause, cause.__traceback__))

    def to_tuple(self):
        return self.errno, "", self.errmsg

    def __str__(self):
        return (f'{self.__class__.__name__}: self.errno = {self.errno}, '
                f'self.errcode = {self.errcode}, self.errmsg = {self.errmsg}, '
                f'self.exception = {self.exception}')


class VolumeException(VolumesError):
    '''
    Although "VolumeException" sounds like a volumes puign-wide exception it is
    not one. And promoting it to such an exception can cause bugs (although
    there only few such instances but those are better avoided now) since the
    order of the "except" clauses would matter then, unlike now. Use
    VolumesError instead for blanket-catching volumes plugin exceptions.
    '''
    pass


class MetadataMgrException(VolumesError):
    pass


class IndexException(VolumesError):
    pass


class OpSmException(VolumesError):
    pass


class InvalidUuidError(VolumesError):
    pass


class SubvolAutoUpgradeDeferred(VolumesError):
    '''
    Raised when subvol auto-upgrade has to be skipped and deferred until a
    later op, e.g. because MDS has not been upgraded yet or because subvol is
    involved in an ongoing clone. errmsg tells why.
    '''

    def __init__(self, errmsg):
        super().__init__(error_code=ENOTSUP, errmsg=errmsg)


class V2UpgradeError(VolumesError):
    '''
    Subvol auto-upgrade from v2 to v3.
    '''

    def __init__(self, exception=None, errmsg=None):
        if exception is None:
            super().__init__(error_code=EIO, errmsg=errmsg)
        else:
            super().__init__(exception=exception)
        self.errmsg = f'Error upgrading subvol from v2 to v3: {self.errmsg}'


class V1UpgradeError(VolumesError):
    '''
    Subvol auto-upgrade from v1 to v3.
    '''

    def __init__(self, exception=None, errmsg=None):
        if exception is None:
            super().__init__(error_code=EIO, errmsg=errmsg)
        else:
            super().__init__(exception=exception)
        self.errmsg = f'Error upgrading subvol from v1 to v3: {self.errmsg}'


class EvictionError(VolumesError):
    pass


class NotImplementedException(Exception):
    pass

class JobDeferred(Exception):
    """
    Raised by an async job (from execute_job()) that cannot make progress
    right now (e.g., the subvolume it operates on is quarantined). The job
    is skipped with an exponential backoff instead of being retried on every
    pass. Intentionally not a VolumeException so that the generic handlers in
    the job implementations let it through.
    """
    pass

def is_quarantined_error(e):
    """
    Check if an exception (VolumeException, MetadataMgrException, ...) was
    caused by a quarantined subvolume. The MDS rejects access to inodes under
    a quarantined subvolume with EACCES for clients that lack quarantine
    access (q/Q) -- which includes the mgr, whose 'allow *' does not imply it.
    Since the mgr's caps otherwise permit everything, EACCES is only expected
    due to quarantine.
    """
    return getattr(e, 'errno', None) == -EACCES

class ClusterTimeout(Exception):
    """
    Exception indicating that we timed out trying to talk to the Ceph cluster,
    either to the mons, or to any individual daemon that the mons indicate ought
    to be up but isn't responding to us.
    """
    pass

class ClusterError(Exception):
    """
    Exception indicating that the cluster returned an error to a command that
    we thought should be successful based on our last knowledge of the cluster
    state.
    """
    def __init__(self, action, result_code, result_str):
        self._action = action
        self._result_code = result_code
        self._result_str = result_str

    def __str__(self):
        return (f'{self.__class__.__name__}: {self._result_code} '
                f'"{self._result_str}" while {self._action}')
