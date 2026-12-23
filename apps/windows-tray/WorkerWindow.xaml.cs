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
    private bool stoppingNow;
    private bool quitting;
    private bool accepted; // the join code is spent; the rest of the join needs none
    private readonly Updates updates;
    private readonly Forms.ToolStripMenuItem trayUpdate;
    private readonly DispatcherTimer updateClock = new() { Interval = TimeSpan.FromMinutes(15) };
    private string? fleetRelease;
    private bool updating; // the owner chose to update; it runs once the worker is Off
    private bool checksDue; // checks wait until the owner opens the window

    public WorkerWindow()
    {
        InitializeComponent();
        trayToggle = new Forms.ToolStripMenuItem("Turn On") { Enabled = false };
        trayToggle.Click += (_, _) => Dispatcher.InvokeAsync(Switch);
        var menu = new Forms.ContextMenuStrip();
        menu.Items.Add("Open Mycelium", null, (_, _) => Dispatcher.InvokeAsync(Reveal));
        menu.Items.Add(trayToggle);
        trayUpdate = new Forms.ToolStripMenuItem("Update Mycelium") { Visible = false };
        trayUpdate.Click += (_, _) => Dispatcher.InvokeAsync(InstallUpdate);
        menu.Items.Add(trayUpdate);
        menu.Items.Add("Quit Mycelium", null, (_, _) => Dispatcher.InvokeAsync(Quit));
        tray = new Forms.NotifyIcon
        {
            Text = "Mycelium",
            Icon = System.Drawing.SystemIcons.Application,
            ContextMenuStrip = menu,
            Visible = true,
        };
        tray.DoubleClick += (_, _) => Dispatcher.InvokeAsync(Reveal);
        tray.BalloonTipClicked += (_, _) => Dispatcher.InvokeAsync(Reveal);
        updates = new Updates(() => Dispatcher.Invoke(() => Application.Current.Shutdown()));
        updates.Changed += () => Dispatcher.InvokeAsync(ShowUpdate);
        updateClock.Tick += async (_, _) => await LookForUpdate();
        Steps.ItemsSource = steps;
        clock.Tick += (_, _) => { foreach (var s in steps) s.Tick(); };
        Closed += (_, _) => { tray.Dispose(); menu.Dispose(); };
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

    /// At sign-in only the tray icon appears, unless a join waits to finish.
    /// After an update it carries on as it was: hidden or open, On or Off.
    public async void Open(bool inTray, bool turnOn, string? updatedTo)
    {
        if (!inTray)
            Show();
        await LoadStatus(turnOn);
        if (updatedTo != null && updatedTo != Updates.Number)
            ShowUpdateRow("The update didn't install", "This version still works. Mycelium offers the update again shortly.", false);
        updateClock.Start();
        if (turnOn && Controls.Visibility == Visibility.Visible)
            Switch();
        if (updatedTo == null || updatedTo == Updates.Number)
            await LookForUpdate();
    }

    private async Task LookForUpdate()
    {
        try
        {
            if (Controls.Visibility == Visibility.Visible)
            {
                fleetRelease = await FleetRelease() ?? fleetRelease;
                if (fleetRelease == null)
                    return; // the fleet is out of reach, so its version is unknown
            }
            ShowUpdate();
            await updates.Check(fleetRelease);
        }
        catch (Exception)
        {
            // Offline, or not published yet: the next look settles it.
        }
    }

    private static async Task<string?> FleetRelease()
    {
        string config = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "Mycelium", "worker", "config.json");
        using var status = JsonDocument.Parse(await Output(Start("status", "--json", "--config", config)));
        return status.RootElement.TryGetProperty("queue_release", out var release) ? release.GetString() : null;
    }

    private void ShowUpdate()
    {
        bool news = updates.Ready && !trayUpdate.Visible;
        trayUpdate.Visible = updates.Ready;
        if (updating)
            return;
        if (updates.Ready)
            ShowUpdateRow("Update ready", (updates.Notes + "\n" + (worker == null
                ? "Mycelium reopens when it's done."
                : "Jobs save and move first. Mycelium turns back On when it's done.")).Trim(), true);
        else if (updates.Error.Length > 0)
            ShowUpdateRow("The update didn't install", updates.Error, false);
        else if (string.CompareOrdinal(fleetRelease, Updates.Release) > 0)
            ShowUpdateRow("Your fleet has a newer version", "Getting it now. This PC can keep lending meanwhile.", false);
        else
            Update.Visibility = Visibility.Collapsed;
        if (news && !IsVisible)
            tray.ShowBalloonTip(5000, "Mycelium update ready", "Click to see what's new.", Forms.ToolTipIcon.None);
    }

    private void ShowUpdateRow(string title, string detail, bool ready)
    {
        Update.Visibility = Visibility.Visible;
        UpdateTitle.Text = title;
        UpdateDetail.Text = detail;
        UpdateButton.Visibility = ready ? Visibility.Visible : Visibility.Collapsed;
        UpdateButton.IsEnabled = ready && !busy;
    }

    private void InstallUpdate(object sender, RoutedEventArgs e) => InstallUpdate();

    private async void InstallUpdate()
    {
        if (!updates.Ready || busy || updating)
            return;
        updating = true;
        ShowUpdateRow("Updating", worker == null ? "Mycelium reopens when it's done." : "Saving this PC's jobs first.", false);
        if (worker != null)
        {
            if (!stopping)
                RequestOff(); // Switch installs once the worker has ended
            return;
        }
        await RunInstaller(turnOn: false);
    }

    private async Task RunInstaller(bool turnOn)
    {
        await updates.Install((IsVisible ? "" : "--tray ") + (turnOn ? "--on" : ""));
        // Reached only when the installer didn't take over.
        updating = false;
        ShowUpdate();
    }

    public async void Reveal()
    {
        Show();
        if (WindowState == WindowState.Minimized)
            WindowState = WindowState.Normal;
        Activate();
        if (checksDue && !busy && worker == null)
            await Qualify(false);
    }

    private void Quit()
    {
        quitting = true;
        if (worker != null)
        {
            if (!stopping)
                RequestOff();
        }
        else if (!busy)
            Application.Current.Shutdown();
        else
            quitting = false;
    }

    private async Task LoadStatus(bool turningOn = false)
    {
        try
        {
            string value = await Call("status");
            bool enrolled = value != "setup" && value != "resume";
            accepted = value == "resume";
            Enrollment.Visibility = enrolled ? Visibility.Collapsed : Visibility.Visible;
            Controls.Visibility = enrolled ? Visibility.Visible : Visibility.Collapsed;
            Storage.Text = enrolled ? value : "";
            if (enrolled)
            {
                SetState("Off", "");
                checksDue = true;
                if (IsVisible && !turningOn)
                    await Qualify(false);
            }
            else
            {
                LoadStorageDrives();
                SetState("Join the fleet", StorageDrive.Items.Count == 0
                    ? "Mycelium needs a fixed local NTFS drive for worker data."
                    : "");
                if (accepted)
                {
                    Reveal();
                    await Join();
                }
                else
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
                ? "Your fleet is on this network. Run myce invite --app on one of its machines and type the code here."
                : "No fleet found on this network. Connect to its network, or get a code that includes its address: myce invite --app --queue HOST.";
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
        bool claimed = accepted || steps.Any(s => s.Id == "verify" && s.State == "done");
        JoinButton.IsEnabled = !busy && StorageDrive.Items.Count > 0 && (claimed || Code.Text.Trim().Length > 0);
        Code.IsEnabled = !busy && !claimed;
        StorageDrive.IsEnabled = !busy;
        MoveButton.IsEnabled = !busy && worker == null;
        RetryButton.IsEnabled = !busy && worker == null;
        ToggleButton.IsEnabled = !busy && !stoppingNow;
        trayToggle.Enabled = Controls.Visibility == Visibility.Visible && ToggleButton.IsEnabled;
        trayToggle.Text = worker == null ? "Turn On" : stopping ? "Stop now" : "Turn Off";
        ToggleButton.Content = worker == null ? "Turn _On" : stopping ? "_Stop now" : "Turn _Off";
        if (updates?.Ready == true)
            ShowUpdate();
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

    private async void Join(object sender, RoutedEventArgs e) => await Join();

    private async Task Join()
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
                ("wsl", "Turn on WSL2 in Windows"), ("linux", "Set up a private Linux space for jobs"), ("sandbox", "Check that jobs stay inside it"),
                ("register", "Add this PC to the fleet, Off"), ("checks", "Test the GPU and drive") })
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
            bool claimed = accepted || steps.Any(s => s.Id == "verify" && s.State == "done");
            SetState("Setup incomplete", claimed
                ? "Your code still counts. Follow the note below, then click Join fleet to carry on."
                : "See the note below. If the code was used or expired, run myce invite --app for a new one.");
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
            await Configure("move", path, null, "Moving storage", "Keep Mycelium open while it moves its files.");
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
        checksDue = false;
        Qualification.Text = "Testing the GPU and drive. This takes up to two minutes.";
        SetState("Off", "");
        var checks = Steps.IsVisible ? steps.FirstOrDefault(s => s.Id == "checks") : null;
        checks?.Apply(new StepEvent("checks", "running", "Up to two minutes", 0, 0));
        clock.Start();
        try
        {
            Qualification.Text = await Call("qualify", retry: retry);
            checks?.Apply(new StepEvent("checks", "done", Qualification.Text, 0, 0));
        }
        catch (Exception err)
        {
            Qualification.Text = "The checks could not run. " + err.Message;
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
        if (busy)
            return;
        if (worker != null)
        {
            RequestOff();
            return;
        }
        string detail = "";
        try
        {
            using var proc = Personal("run");
            worker = proc;
            SetState("Starting", "Getting this PC ready for jobs.");
            var errors = LastError(proc);
            while (await proc.StandardOutput.ReadLineAsync() is string line)
                if (line == "ready" && !stopping)
                    SetState("On", "This PC is taking jobs from your fleet.");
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
            stopping = stoppingNow = false;
            SetState(detail.Length == 0 ? "Off" : "Worker stopped", detail);
            if (updating && detail.Length == 0)
                await RunInstaller(turnOn: true);
            else if (updating)
            {
                updating = false; // the worker's own problem comes first
                ShowUpdate();
            }
            else if (quitting && detail.Length == 0)
                Application.Current.Shutdown();
            else if (quitting)
            {
                quitting = false;
                Reveal();
            }
        }
    }

    /// The first press switches Off and lets jobs save. The next stops them now.
    private void RequestOff()
    {
        if (worker == null || stoppingNow)
            return;
        stoppingNow = stopping;
        stopping = true;
        SetState(stoppingNow ? "Stopping" : "Switching off",
            stoppingNow ? "Jobs restart elsewhere from their last save."
                : "Saving this PC's jobs so other machines can carry on.");
        worker.StandardInput.WriteLine("off");
        worker.StandardInput.Flush();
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
        using var proc = Personal(action, data);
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
        return await Output(Personal(action, data, retry), input);
    }

    private static async Task<string> Output(Process started, string? input = null)
    {
        using var proc = started;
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

    private static Process Personal(string action, string? data = null, bool retry = false)
    {
        List<string> arguments = ["_personal-windows", action];
        if (retry)
            arguments.Add("--retry");
        if (data != null)
            arguments.AddRange(["--data", data]);
        return Start([.. arguments]);
    }

    private static Process Start(params string[] arguments)
    {
        var start = new ProcessStartInfo(Path.Combine(AppContext.BaseDirectory, "myce.exe"))
        {
            CreateNoWindow = true,
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        foreach (string argument in arguments)
            start.ArgumentList.Add(argument);
        return Process.Start(start) ?? throw new InvalidOperationException("Could not start Mycelium.");
    }
}
