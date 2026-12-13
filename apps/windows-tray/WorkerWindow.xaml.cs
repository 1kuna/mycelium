using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.IO;
using System.Threading.Tasks;
using System.Windows;
using Microsoft.Win32;
using Forms = System.Windows.Forms;

namespace Mycelium.Windows;

public partial class WorkerWindow : Window
{
    private readonly Forms.NotifyIcon tray;
    private readonly Forms.ToolStripMenuItem trayToggle;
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
            Icon = System.Drawing.SystemIcons.Application,
            ContextMenuStrip = menu,
            Visible = true,
        };
        tray.DoubleClick += (_, _) => Dispatcher.InvokeAsync(Reveal);
        Loaded += async (_, _) => await LoadStatus();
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
            }
        }
        catch (Exception err)
        {
            SetState("Setup unavailable", err.Message);
        }
    }

    private void SetState(string state, string detail)
    {
        State.Text = state;
        Detail.Text = detail;
        Detail.Visibility = detail.Length == 0 ? Visibility.Collapsed : Visibility.Visible;
        tray.Text = "Mycelium · " + state;
        JoinButton.IsEnabled = !busy && StorageDrive.Items.Count > 0;
        Invite.IsEnabled = !busy;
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
        string invite = Invite.Password;
        Invite.Clear();
        await Configure("join", path, invite, "Joining", "Setting up the dedicated WSL2 distro and joining the fleet.");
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
        try
        {
            Qualification.Text = await Call("qualify", retry: retry);
        }
        catch (Exception err)
        {
            Qualification.Text = "Qualification unavailable. " + err.Message;
        }
        finally
        {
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
