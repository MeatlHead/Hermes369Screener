# Minimal launcher UI: starts the service, opens the dashboard in your browser.
from kivy.app import App
from kivy.uix.boxlayout import BoxLayout
from kivy.uix.button import Button
from kivy.uix.label import Label
from kivy.utils import platform

URL = "http://127.0.0.1:8000/"


def open_url(url):
    try:
        from jnius import autoclass
        Intent = autoclass("android.content.Intent")
        Uri = autoclass("android.net.Uri")
        act = autoclass("org.kivy.android.PythonActivity").mActivity
        i = Intent(Intent.ACTION_VIEW, Uri.parse(url))
        i.setFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        act.startActivity(i)
    except Exception:
        import webbrowser
        webbrowser.open(url)


def start_service():
    from android import AndroidService
    s = AndroidService("MTF Screener", "Server running on localhost:8000")
    s.start("go")


def stop_service():
    try:
        from android import AndroidService
        AndroidService().stop()
    except Exception:
        pass
    try:
        import urllib.request
        urllib.request.urlopen(URL + "api/shutdown", timeout=3)
    except Exception:
        pass


def ask_battery_exemption():
    try:
        from jnius import autoclass
        Intent = autoclass("android.content.Intent")
        Settings = autoclass("android.provider.Settings")
        Uri = autoclass("android.net.Uri")
        act = autoclass("org.kivy.android.PythonActivity").mActivity
        i = Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS)
        i.setData(Uri.parse("package:" + act.getPackageName()))
        act.startActivity(i)
    except Exception as e:
        print("battery exemption:", e)


class ScreenerApp(App):
    def build(self):
        root = BoxLayout(orientation="vertical", padding=24, spacing=16)
        self.status = Label(text="Starting server...", font_size="18sp")
        root.add_widget(self.status)
        for text, fn in (
            ("Open dashboard", lambda *_: open_url(URL)),
            ("Allow 24/7 (disable battery limits)", lambda *_: ask_battery_exemption()),
            ("Stop server", lambda *_: (stop_service(), setattr(self.status, "text", "Server stopped"))),
        ):
            root.add_widget(Button(text=text, on_release=fn, size_hint_y=None, height=120))
        return root

    def on_start(self):
        if platform == "android":
            from android.permissions import request_permissions, Permission
            request_permissions([Permission.POST_NOTIFICATIONS]
                                if hasattr(Permission, "POST_NOTIFICATIONS") else [])
            start_service()
            self.status.text = "Server running\n" + URL


if __name__ == "__main__":
    ScreenerApp().run()
