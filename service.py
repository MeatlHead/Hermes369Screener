# Background service: runs screenerv2's HTTP server on 127.0.0.1:8000.
# Runs as a foreground service so Android keeps it alive 24/7.
import webbrowser
webbrowser.open = lambda *a, **k: False   # no auto-open from the service

try:
    from jnius import autoclass
    PythonService = autoclass("org.kivy.android.PythonService")
    Context = autoclass("android.content.Context")
    PowerManager = autoclass("android.os.PowerManager")
    svc = PythonService.mService
    pm = svc.getSystemService(Context.POWER_SERVICE)
    _wl = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "screener:server")
    _wl.acquire()          # keep CPU awake with screen off
except Exception as e:
    print("wakelock failed:", e, flush=True)

import screenerv2
screenerv2.main()
