# Call a class method that writes 4 KiB of 'x' to an object and returns data,
# and print the results of the request and of the method, and the data.
#
# The rados module of Python cannot ask for the data of a write (RETURNVEC).
# The OSDs need --osd_class_load_list=* --osd_class_default_list=*
#
# returnvec.py <pool> <object> <offset> [first|last]
#
# With "first" or "last", the request also has a read of the first 6 bytes of
# the object, before or after the call, and its data is printed, too. After the
# read ("first"), the method reads the same bytes and returns them.
import ctypes
import json
import sys

SCRIPT = """
function write_and_answer(input, output)
  local offset, read = input:str():match('(%d+) ?(%a*)')
  local answer = 'answer'
  if read == 'first' then
    answer = objclass.read(0, 6):str()
  end
  local data = bufferlist.new()
  data:append(string.rep('x', 4096))
  objclass.write(tonumber(offset), 4096, data)
  output:append(answer)
end
objclass.register(write_and_answer)
"""
RETURNVEC = 1024  # LIBRADOS_OPERATION_RETURNVEC

librados = ctypes.CDLL('librados.so.2')
librados.rados_create_read_op.restype = ctypes.c_void_p


def check(ret, what):
    if ret < 0:
        sys.exit(f'{what} failed: {ret}')


pool, obj, *args = sys.argv[1:]
cluster = ctypes.c_void_p()
ioctx = ctypes.c_void_p()
check(librados.rados_create(ctypes.byref(cluster), None), 'rados_create')
check(librados.rados_conf_parse_env(cluster, None), 'rados_conf_parse_env')
check(librados.rados_connect(cluster), 'rados_connect')
check(librados.rados_ioctx_create(cluster, pool.encode(), ctypes.byref(ioctx)),
      'rados_ioctx_create')

cmd = json.dumps({
    'script': SCRIPT,
    'handler': 'write_and_answer',
    'input': ' '.join(args),
}).encode()
out = ctypes.create_string_buffer(4096)
out_len = ctypes.c_size_t()
method_ret = ctypes.c_int()
data = ctypes.create_string_buffer(6)
data_len = ctypes.c_size_t()
read_ret = ctypes.c_int()


def add_read():
    librados.rados_read_op_read(
        op, ctypes.c_uint64(0), ctypes.c_size_t(len(data)), data,
        ctypes.byref(data_len), ctypes.byref(read_ret))


op = ctypes.c_void_p(librados.rados_create_read_op())
if 'first' in args:
    add_read()
librados.rados_read_op_exec_user_buf(
    op, b'lua', b'eval_json', cmd, ctypes.c_size_t(len(cmd)),
    out, ctypes.c_size_t(len(out)), ctypes.byref(out_len),
    ctypes.byref(method_ret))
if 'last' in args:
    add_read()
ret = librados.rados_read_op_operate(op, ioctx, obj.encode(), RETURNVEC)
print(ret, method_ret.value, out.raw[:out_len.value].decode(),
      *([data.raw[:data_len.value].decode()] if len(args) > 1 else []))

librados.rados_release_read_op(op)
librados.rados_ioctx_destroy(ioctx)
librados.rados_shutdown(cluster)
