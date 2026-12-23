using System;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using NetSparkleUpdater;
using NetSparkleUpdater.Configurations;
using NetSparkleUpdater.Enums;
using NetSparkleUpdater.Interfaces;
using NetSparkleUpdater.SignatureVerifiers;

namespace Mycelium.Windows;

/// Keeps the app at its fleet's version. NetSparkle downloads the installer in
/// the background and checks its signature, again right before running it.
/// Every version a fleet runs is a public release under the same name, so the
/// fleet's version says which installer this PC needs. Events arrive on any
/// thread.
public sealed class Updates
{
    private static readonly Assembly app = Assembly.GetExecutingAssembly();
    /// The fleet version this app was built as.
    public static readonly string Release = app.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? "";
    /// The number installers and updates compare.
    public static readonly string Number = app.GetName().Version?.ToString(3) ?? "0.0.0";

    private readonly SparkleUpdater sparkle;
    private AppCastItem? item;
    private string installer = "";

    public bool Ready => installer.Length > 0;
    public string Notes { get; private set; } = "";
    public string Error { get; private set; } = "";
    public event Action? Changed;

    public Updates(Action exit)
    {
        sparkle = new SparkleUpdater("", new Ed25519Checker(SecurityMode.OnlyVerifySoftwareDownloads, Built("UpdateKey")))
        {
            Configuration = new DefaultConfiguration(new Installed()),
            UserInteractionMode = UserInteractionMode.DownloadNoInstall,
            RelaunchAfterUpdate = true,
            RestartExecutablePath = AppContext.BaseDirectory,
            RestartExecutableName = "Mycelium.exe",
            RelaunchAfterUpdateCommandPrefix = "start \"\" ",
            CustomInstallerArguments = "/passive /norestart",
        };
        sparkle.CloseApplication += () => exit();
        sparkle.DownloadFinished += (_, path) => { installer = path; Error = ""; Changed?.Invoke(); };
        sparkle.DownloadedFileIsCorrupt += (_, _) => Fail("The download was damaged. Mycelium will fetch it again.");
        sparkle.InstallUpdateFailed += (reason, _) => { Fail("The installer could not start: " + reason); return true; };
    }

    /// Looks for the fleet's version, or the newest before this PC has joined.
    public async Task Check(string? fleet)
    {
        if (Ready && (fleet == null || item?.Title == fleet))
            return;
        string feed = Built("UpdateFeed");
        if (feed.Length == 0)
            feed = "https://github.com/1kuna/mycelium/releases/" + (fleet == null ? "latest/download" : "download/" + fleet) + "/appcast-windows.xml";
        sparkle.AppCastUrl = feed;
        var found = await sparkle.CheckForUpdatesQuietly(ignoreSkippedVersions: true);
        if (found.Status != UpdateStatus.UpdateAvailable)
            return;
        item = found.Updates[0];
        installer = "";
        Notes = string.Join("\n", (item.Description ?? "").Split('\n').Take(2));
        await sparkle.InitAndBeginDownload(item);
    }

    /// Runs the installer after this app exits, then opens the app again, also
    /// when the installer failed or was declined.
    public async Task Install(string arguments)
    {
        sparkle.RelaunchAfterUpdateCommandSuffix = $"--after-update {item!.Version} {arguments}";
        await sparkle.InstallUpdate(item, installer);
    }

    private void Fail(string reason)
    {
        installer = "";
        Error = reason;
        Changed?.Invoke();
    }

    private static string Built(string name) =>
        app.GetCustomAttributes<AssemblyMetadataAttribute>().FirstOrDefault(a => a.Key == name)?.Value ?? "";

    private sealed class Installed : IAssemblyAccessor
    {
        public string AssemblyCompany => "Mycelium";
        public string AssemblyCopyright => "";
        public string AssemblyDescription => "";
        public string AssemblyTitle => "Mycelium";
        public string AssemblyProduct => "Mycelium";
        public string AssemblyVersion => Number;
    }
}
