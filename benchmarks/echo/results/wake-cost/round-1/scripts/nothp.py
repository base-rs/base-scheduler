"""nothp.py COMMAND...: run COMMAND with transparent huge pages disabled for it and its children (PR_SET_THP_DISABLE)."""
import ctypes, os, sys
if ctypes.CDLL(None, use_errno=True).prctl(41, 1, 0, 0, 0) != 0:
    raise OSError(ctypes.get_errno(), "prctl(PR_SET_THP_DISABLE)")
os.execvp(sys.argv[1], sys.argv[1:])
