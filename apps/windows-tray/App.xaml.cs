using System.Threading;
using System.Windows;

namespace Mycelium.Windows;

public partial class App : Application
{
    private Mutex? instance;

    protected override void OnStartup(StartupEventArgs e)
    {
        base.OnStartup(e);
        instance = new Mutex(true, @"Local\Mycelium.Windows.Tray", out bool first);
        if (!first)
        {
            Shutdown();
            return;
        }
        MainWindow = new WorkerWindow();
        MainWindow.Show();
    }

    protected override void OnExit(ExitEventArgs e)
    {
        instance?.Dispose();
        base.OnExit(e);
    }
}
