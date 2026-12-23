using System;
using System.Threading;
using System.Windows;

namespace Mycelium.Windows;

public partial class App : Application
{
    private Mutex? instance;
    private EventWaitHandle? show;

    protected override void OnStartup(StartupEventArgs e)
    {
        base.OnStartup(e);
        instance = new Mutex(true, @"Local\Mycelium.Windows.Tray", out bool first);
        // Opening Mycelium again shows the window of the one in the tray.
        show = new EventWaitHandle(false, EventResetMode.AutoReset, @"Local\Mycelium.Windows.Show");
        if (!first)
        {
            show.Set();
            Shutdown();
            return;
        }
        var window = new WorkerWindow();
        MainWindow = window;
        ThreadPool.RegisterWaitForSingleObject(show, (_, _) => Dispatcher.InvokeAsync(window.Reveal), null, Timeout.Infinite, false);
        int update = Array.IndexOf(e.Args, "--after-update");
        window.Open(inTray: Array.IndexOf(e.Args, "--tray") >= 0, turnOn: Array.IndexOf(e.Args, "--on") >= 0,
            updatedTo: update >= 0 && update + 1 < e.Args.Length ? e.Args[update + 1] : null);
    }

    protected override void OnExit(ExitEventArgs e)
    {
        instance?.Dispose();
        base.OnExit(e);
    }
}
