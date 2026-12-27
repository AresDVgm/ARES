"""Local Windows credential storage for the optional Yellowstone stream."""
import ctypes
from ctypes import wintypes
import os
from pathlib import Path
import tempfile

PATH=Path(os.environ.get('LOCALAPPDATA') or Path.home()/'.config')/'ARES'/'yellowstone-token.dpapi'

class Blob(ctypes.Structure):
    _fields_=[('size',wintypes.DWORD),('pointer',ctypes.POINTER(ctypes.c_ubyte))]

def _crypt(raw, protect):
    if os.name!='nt':
        raise OSError('Windows credential storage is unavailable')
    source=(ctypes.c_ubyte*len(raw)).from_buffer_copy(raw)
    input_blob=Blob(len(raw),ctypes.cast(source,ctypes.POINTER(ctypes.c_ubyte)))
    output_blob=Blob()
    crypt=ctypes.windll.crypt32
    function=crypt.CryptProtectData if protect else crypt.CryptUnprotectData
    function.argtypes=[ctypes.POINTER(Blob),wintypes.LPCWSTR if protect else ctypes.c_void_p,
                       ctypes.POINTER(Blob),ctypes.c_void_p,ctypes.c_void_p,wintypes.DWORD,ctypes.POINTER(Blob)]
    function.restype=wintypes.BOOL
    try:
        if not function(ctypes.byref(input_blob),None,None,None,None,1,ctypes.byref(output_blob)):
            raise OSError('Windows credential protection failed')
        return ctypes.string_at(output_blob.pointer,output_blob.size)
    finally:
        ctypes.memset(source,0,len(raw))
        if output_blob.pointer:
            if not protect:ctypes.memset(output_blob.pointer,0,output_blob.size)
            ctypes.windll.kernel32.LocalFree(ctypes.cast(output_blob.pointer,ctypes.c_void_p))

def valid_token(token):
    return isinstance(token,str) and 1<=len(token)<=1024 and all(33<=ord(char)<=126 for char in token)

def save_token(token,path=PATH):
    if not valid_token(token):raise ValueError('Invalid token format')
    path.parent.mkdir(parents=True,exist_ok=True)
    encrypted=_crypt(token.encode('ascii'),True)
    with tempfile.NamedTemporaryFile(dir=path.parent,prefix='yellowstone-',suffix='.tmp',delete=False) as file:
        temporary=Path(file.name)
        file.write(encrypted)
    try:os.replace(temporary,path)
    finally:
        if temporary.exists():temporary.unlink()

def load_token(path=PATH):
    if not path.is_file():return ''
    if path.stat().st_size>16384:raise ValueError('Invalid protected credential')
    token=_crypt(path.read_bytes(),False).decode('ascii')
    if not valid_token(token):raise ValueError('Invalid protected credential')
    return token

