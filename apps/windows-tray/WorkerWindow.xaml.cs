using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Collections.ObjectModel;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Threading;
using Microsoft.Win32;
using Forms = System.Windows.Forms;

namespace Mycelium.Windows;

public partial class WorkerWindow : Window
{
    private readonly Forms.NotifyIcon tray;
    private readonly Forms.ToolStripMenuItem trayToggle;
    private readonly ObservableCollection<JoinStep> steps = [];
    private readonly DispatcherTimer clock = new() { Interval = TimeSpan.FromSeconds(1) };
    private Process? worker;
    private bool busy;
    private bool stopping;
    private bool quitting;

    public WorkerWindow()
    {
        InitializeComponent();
        trayToggle = new Forms.ToolStripMenuItem("Turn On") { Enabled = false };
        trayToggle.Click += (_, _) => Dispatcher.InvokeAsync(Switch);
        var menu = new Forms.ContextMenuStrip();
        menu.Items.Add("Open Mycelium", null, (_, _) => Dispatcher.InvokeAsync(Reveal));
        menu.Items.Add(trayToggle);
        menu.Items.Add("Quit Mycelium", null, (_, _) => Dispatcher.InvokeAsync(Quit));
        tray = new Forms.NotifyIcon
        {
            Text = "Mycelium",
            Icon = TrayIcon(),
            ContextMenuStrip = menu,
            Visible = true,
        };
        tray.DoubleClick += (_, _) => Dispatcher.InvokeAsync(Reveal);
        Icon = System.Windows.Media.Imaging.BitmapFrame.Create(Resource("app.ico"));
        // Follow the taskbar between light and dark.
        UserPreferenceChangedEventHandler theme = (_, e) =>
        {
            if (e.Category == UserPreferenceCategory.General)
                Dispatcher.InvokeAsync(() => { var old = tray.Icon; tray.Icon = TrayIcon(); old?.Dispose(); });
        };
        SystemEvents.UserPreferenceChanged += theme;
        Closed += (_, _) => SystemEvents.UserPreferenceChanged -= theme;
        Steps.ItemsSource = steps;
        clock.Tick += (_, _) => { foreach (var s in steps) s.Tick(); };
        Loaded += async (_, _) => await LoadStatus();
        Closed += (_, _) => { tray.Dispose(); menu.Dispose(); };
    }

    private static Stream Resource(string name) =>
        typeof(WorkerWindow).Assembly.GetManifestResourceStream(name)
        ?? throw new InvalidOperationException($"The app was built without {name}.");

    /// The mark in the taskbar's colour scheme: dark on a light taskbar.
    private static System.Drawing.Icon TrayIcon()
    {
        bool light = Registry.GetValue(@"HKEY_CURRENT_USER\Software\Microsoft\Windows\CurrentVersion\Themes\Personalize",
            "SystemUsesLightTheme", 0) is int v && v == 1;
        using var stream = Resource(light ? "tray-light.ico" : "tray-dark.ico");
        return new System.Drawing.Icon(stream, Forms.SystemInformation.SmallIconSize);
    }

    protected override void OnClosing(CancelEventArgs e)
    {
        base.OnClosing(e);
        if (!quitting || worker != null || busy)
        {
            e.Cancel = true;
            Hide();
        }
    }

    private void Reveal()
    {
        Show();
        if (WindowState == WindowState.Minimized)
            WindowState = WindowState.Normal;
        Activate();
    }

    private void Quit()
    {
        quitting = true;
        if (worker != null)
            RequestOff();
        else if (!busy)
            Application.Current.Shutdown();
        else
            quitting = false;
    }

    private async Task LoadStatus()
    {
        try
        {
            string value = await Call("status");
            bool enrolled = value != "setup";
            Enrollment.Visibility = enrolled ? Visibility.Collapsed : Visibility.Visible;
            Controls.Visibility = enrolled ? Visibility.Visible : Visibility.Collapsed;
            Storage.Text = enrolled ? value : "";
            if (enrolled)
            {
                SetState("Off", "");
                await Qualify(false);
            }
            else
            {
                LoadStorageDrives();
                SetState("Join the fleet", StorageDrive.Items.Count == 0
                    ? "Mycelium needs a fixed local NTFS drive for worker data."
                    : "");
                _ = LookForFleet();
            }
        }
        catch (Exception err)
        {
            SetState("Setup unavailable", err.Message);
        }
    }

    private async Task LookForFleet()
    {
        Network.Text = "Looking for a Mycelium fleet on this network…";
        try
        {
            Network.Text = await Call("discover") == "found"
                ? "A Mycelium fleet is on this network. Enter the code from myce invite --app."
                : "No fleet answered on this network. Ask for a code with an address (myce invite --app --queue HOST).";
        }
        catch (Exception err)
        {
            Network.Text = "Could not look for a fleet on this network: " + err.Message;
        }
    }

    private void CodeChanged(object sender, System.Windows.Controls.TextChangedEventArgs e) => SetState(State.Text, Detail.Text);

    private void SetState(string state, string detail)
    {
        State.Text = state;
        Detail.Text = detail;
        Detail.Visibility = detail.Length == 0 ? Visibility.Collapsed : Visibility.Visible;
        tray.Text = "Mycelium · " + state;
        // Once the code is verified a retry resumes from the saved enrollment.
        bool claimed = steps.Any(s => s.Id == "verify" && s.State == "done");
        JoinButton.IsEnabled = !busy && StorageDrive.Items.Count > 0 && (claimed || Code.Text.Trim().Length > 0);
        Code.IsEnabled = !busy;
        StorageDrive.IsEnabled = !busy;
        MoveButton.IsEnabled = !busy && worker == null;
        RetryButton.IsEnabled = !busy && worker == null;
        ToggleButton.IsEnabled = !busy && !stopping;
        trayToggle.Enabled = Controls.Visibility == Visibility.Visible && ToggleButton.IsEnabled;
        trayToggle.Text = worker == null ? "Turn On" : "Turn Off";
        ToggleButton.Content = worker == null ? "Turn _On" : "Turn _Off";
    }

    private sealed record StorageOption(string Root, long Free, string Label);

    private void LoadStorageDrives()
    {
        const double gib = 1L << 30;
        var drives = new List<StorageOption>();
        foreach (var drive in DriveInfo.GetDrives())
        {
            try
            {
                if (drive.DriveType != DriveType.Fixed || !drive.IsReady || drive.DriveFormat != "NTFS")
                    continue;
                string root = drive.RootDirectory.FullName;
                long free = drive.AvailableFreeSpace;
                long total = drive.TotalSize;
                string label = $"{root}  ·  {total / gib:N0} GiB capacity  ·  {free / gib:N0} GiB free";
                drives.Add(new StorageOption(root, free, label));
            }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
        }
        drives.Sort((a, b) => b.Free.CompareTo(a.Free));
        StorageDrive.ItemsSource = drives;
        if (drives.Count > 0)
            StorageDrive.SelectedIndex = 0;
    }

    private string? ChooseStorage()
    {
        var dialog = new OpenFolderDialog { Title = "Choose a folder for Mycelium storage" };
        if (dialog.ShowDialog(this) != true)
            return null;
        return Path.Combine(dialog.FolderName, "Mycelium");
    }

    private async void Join(object sender, RoutedEventArgs e)
    {
        if (StorageDrive.SelectedItem is not StorageOption drive)
            return;
        string parent = drive.Root;
        string profile = Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);
        if (string.Equals(Path.GetPathRoot(profile), drive.Root, StringComparison.OrdinalIgnoreCase))
            parent = profile;
        string path = Path.Combine(parent, "Mycelium");
        string code = Code.Text.Trim();
        // A retry after the code was accepted keeps the finished steps.
        if (!steps.Any(s => s.Id == "verify" && s.State == "done"))
        {
            steps.Clear();
            foreach (var (id, title) in new[] {
                ("find", "Find the fleet"), ("verify", "Verify the join code"),
                ("linux", "Set up the Linux (WSL2) environment"), ("sandbox", "Start the runtime and check its job sandbox"),
                ("register", "Register this PC with the fleet"), ("checks", "Check the GPU, storage and runtimes") })
                steps.Add(new JoinStep(id, title));
        }
        Steps.Visibility = Visibility.Visible;
        clock.Start();
        busy = true;
        SetState("Joining", "You can close this window. Mycelium keeps joining from the tray.");
        try
        {
            await Stream("join", path, code, Apply);
            Code.Clear();
            busy = false;
            await LoadStatus();
        }
        catch (Exception err)
        {
            busy = false;
            if (steps.FirstOrDefault(s => s.Running) is JoinStep running)
                running.Apply(new StepEvent(running.Id, "failed", err.Message, 0, 0));
            bool claimed = steps.Any(s => s.Id == "verify" && s.State == "done");
            SetState("Setup incomplete", claimed
                ? "The code is already accepted. Fix the step below, then click Join fleet to continue."
                : "Check the step below. A spent or expired code needs a new one from myce invite --app.");
            Reveal();
        }
        finally
        {
            clock.Stop();
        }
    }

    private void Apply(StepEvent e)
    {
        if (steps.FirstOrDefault(s => s.Id == e.Step) is JoinStep step)
            step.Apply(e);
    }

    private async void Move(object sender, RoutedEventArgs e)
    {
        string? path = ChooseStorage();
        if (path != null)
            await Configure("move", path, null, "Moving storage", "Keep Mycelium open while it moves the data and WSL2 disk.");
    }

    private async Task Configure(string action, string path, string? input, string state, string detail)
    {
        busy = true;
        SetState(state, detail);
        try
        {
            await Call(action, path, input);
            busy = false;
            await LoadStatus();
        }
        catch (Exception err)
        {
            busy = false;
            SetState(action == "move" ? "Storage move paused" : "Setup incomplete", err.Message);
        }
    }

    private async void Retry(object sender, RoutedEventArgs e) => await Qualify(true);

    private async Task Qualify(bool retry)
    {
        busy = true;
        Qualification.Text = "Checking the storage drive and Windows and WSL2 runtimes.";
        SetState("Off", "");
        var checks = Steps.IsVisible ? steps.FirstOrDefault(s => s.Id == "checks") : null;
        checks?.Apply(new StepEvent("checks", "running", "Checking the storage drive and Windows and WSL2 runtimes", 0, 0));
        clock.Start();
        try
        {
            Qualification.Text = await Call("qualify", retry: retry);
            checks?.Apply(new StepEvent("checks", "done", Qualification.Text, 0, 0));
        }
        catch (Exception err)
        {
            Qualification.Text = "Qualification unavailable. " + err.Message;
            checks?.Apply(new StepEvent("checks", "failed", err.Message, 0, 0));
        }
        finally
        {
            clock.Stop();
            busy = false;
            SetState("Off", "");
        }
    }

    private void Toggle(object sender, RoutedEventArgs e) => Switch();

    private async void Switch()
    {
        if (busy || stopping)
            return;
        if (worker != null)
        {
            RequestOff();
            return;
        }
        string detail = "";
        try
        {
            using var proc = Start("run");
            worker = proc;
            SetState("Connecting", "Starting the Windows worker and WSL2 runtime.");
            var errors = LastError(proc);
            while (await proc.StandardOutput.ReadLineAsync() is string line)
                if (line == "ready" && !stopping)
                    SetState("On", "Windows and WSL2 can accept fleet jobs.");
            await proc.WaitForExitAsync();
            string lastError = await errors;
            detail = proc.ExitCode == 0 ? "" : lastError;
            if (proc.ExitCode != 0 && detail.Length == 0)
                detail = "The worker exited before confirming that it was Off.";
        }
        catch (Exception err)
        {
            detail = err.Message;
        }
        finally
        {
            worker = null;
            stopping = false;
            SetState(detail.Length == 0 ? "Off" : "Worker stopped", detail);
            if (quitting && detail.Length == 0)
                Application.Current.Shutdown();
            else if (quitting)
            {
                quitting = false;
                Reveal();
            }
        }
    }

    private void RequestOff()
    {
        if (worker == null || stopping)
            return;
        stopping = true;
        SetState("Switching Off", "Waiting for the fleet to release local jobs before stopping WSL2.");
        worker.StandardInput.Close();
    }

    private static async Task<string> LastError(Process proc)
    {
        string detail = "";
        while (await proc.StandardError.ReadLineAsync() is string line)
            if (!string.IsNullOrWhiteSpace(line))
                detail = line;
        return detail;
    }

    /// Runs a command whose stdout is JSON step lines and reports each one.
    private static async Task Stream(string action, string data, string input, Action<StepEvent> report)
    {
        using var proc = Start(action, data);
        var errors = LastError(proc);
        await proc.StandardInput.WriteLineAsync(input);
        proc.StandardInput.Close();
        while (await proc.StandardOutput.ReadLineAsync() is string line)
        {
            StepEvent? e = null;
            try { e = JsonSerializer.Deserialize<StepEvent>(line); }
            catch (JsonException) { }
            if (e != null)
                report(e);
        }
        await proc.WaitForExitAsync();
        if (proc.ExitCode != 0)
        {
            string detail = await errors;
            throw new InvalidOperationException(detail.Length > 0 ? detail : "The Mycelium command failed.");
        }
    }

    private static async Task<string> Call(string action, string? data = null, string? input = null, bool retry = false)
    {
        using var proc = Start(action, data, retry);
        var output = proc.StandardOutput.ReadToEndAsync();
        var errors = LastError(proc);
        if (input != null)
            await proc.StandardInput.WriteLineAsync(input);
        proc.StandardInput.Close();
        await proc.WaitForExitAsync();
        if (proc.ExitCode != 0)
        {
            string detail = await errors;
            throw new InvalidOperationException(detail.Length > 0 ? detail : "The Mycelium command failed.");
        }
        return (await output).Trim();
    }

    private static Process Start(string action, string? data = null, bool retry = false)
    {
        var start = new ProcessStartInfo(Path.Combine(AppContext.BaseDirectory, "myce.exe"))
        {
            CreateNoWindow = true,
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        start.ArgumentList.Add("_personal-windows");
        start.ArgumentList.Add(action);
        if (retry)
            start.ArgumentList.Add("--retry");
        if (data != null)
        {
            start.ArgumentList.Add("--data");
            start.ArgumentList.Add(data);
        }
        return Process.Start(start) ?? throw new InvalidOperationException("Could not start Mycelium.");
    }
}
