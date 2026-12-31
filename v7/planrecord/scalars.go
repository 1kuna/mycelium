package planrecord

import (
	"reflect"
	"strings"

	"mycelium/v7/contract"
)

// Scalar values, including timestamps, are denied until named here. Worker
// readings about an owner's presence and power are deliberately omitted.
func init() {
	allowScalars[contract.AttemptReading]("ContainerUse Footprint HighWater CPUSeconds Incomplete Clean Quiet Cores Wants Rate Growth Frozen")
	allowScalars[contract.AttemptRef]("Attempt")
	allowScalars[contract.Build]("Logs Scratch DiskWeight RAM")
	allowScalars[contract.BuildMemory]("Cap Footprint Stopping")
	allowScalars[contract.BuildCleanupHold]("By")
	allowScalars[contract.BuildDiskWait]("At Room")
	allowScalars[contract.BuildRAMWait]("At Room Once Held Most")
	allowScalars[contract.CPUInterval]("At IdleFraction")
	allowScalars[contract.CPUReading]("At Idle ExitCredit")
	allowScalars[contract.Cause]("ExitCode BuildSeconds BuildRepair")
	allowScalars[contract.Comparison]("Matched")
	allowScalars[contract.Device]("MemoryBytes Unified Guest")
	allowScalars[contract.DeviceTiming]("Solo Shared SoloSpread SharedSpread")
	allowScalars[contract.DiskNeeds]("InputBytes OutputBytes CheckpointBytes ScratchBytes MinScratchBytes")
	allowScalars[contract.DiskVolume]("StateRoot CacheRoot WritesUnpaired TotalBytes FreeBytes RoomBytes LentBytes OverBytes")
	allowScalars[contract.EnvironmentPreparation]("RetryAt CleanupElapsed BuildElapsed RegistryWait ShortRAM PeakRAM LimitHit ReservedRAM Stopping HeldRAM Share")
	allowScalars[contract.EnvironmentRecipe]("UnhashedImage StagingEstimate PublicPackages Retarget TargetStaging AllPlatformStagingEstimate")
	allowScalars[contract.Estimate]("MissingBytes Duration Spread Setup BuildRAM BuildRAMFailed Success Samples PeakHost CheckoutHost KindHost KindCard HostPast CardPast PeakCard Cores SaveTime FetchRate")
	allowScalars[contract.ExecutionLane]("ToolProbeFailed ExclusiveGPU PlainCommands GuestRAM")
	allowScalars[contract.ExtensionDeviceHold]("QualificationOnly")
	allowScalars[contract.Fence]("Bytes Cores Until")
	allowScalars[contract.FileRef]("SizeBytes")
	allowScalars[contract.Fill]("Room")
	allowScalars[contract.Form]("Check Private")
	allowScalars[Frame]("Skipped Dropped")
	allowScalars[contract.HostHold]("Until BlockProduction")
	allowScalars[contract.IdleDisk]("ForProduction ForOthers")
	allowScalars[contract.IdleSlot]("Legitimate")
	allowScalars[contract.InputFetch]("Done Total ETA")
	allowScalars[contract.Inventory]("RAMProbes ResidentStages LogicalCPUs RAMBytes Personal SliceCores WheelImages WheelImageProbePending TargetedIsolatedStaging SourceParts UnhashedImages DarwinJobSlots MovesJobs")
	allowScalars[contract.JobCopy]("Missing Takeover")
	allowScalars[contract.JobView]("ProductionHelper VerifiedOnly NoGPUServer ResidentStage Ready Queued WaitingSince Deadline StartBy GiveUpAt Stage RAMProbeTried RAMProbeFloor RAMLimit PriceInputs GroupLimit ReplicaDrain Replica Spare Resumable Thrown Preemptible WallTime Frozen SourceInParts Recheck Logs Ephemeral ReplacementUntil CutOff")
	allowScalars[contract.MachineView]("LastProductionEnd PendingProduction AgentHost Preparing Fresh Silent Lost Allowance Lending RecentInputs DiskLeaving FilesStay AwaitingRAM SetUp CustodyIncomplete BuildRAM ReserveBuildRAM SetupPermits Prewarm PublicEnvironments BuildStaging")
	allowScalars[contract.Opening]("GroupLimit PeakCard Since By Generation Variant Whole Cores Expected Scratch")
	allowScalars[contract.OwnerPresence]("Personal")
	allowScalars[contract.PendingWrite]("ID Peak Remaining")
	allowScalars[contract.PlacementCost]("Version")
	allowScalars[contract.PlacementTime]("Variant HostPeers DevicePeers LowUS HighUS")
	allowScalars[contract.Plan]("ColdFree At VolumeNeed DiskNeed ProductionNeed PublicModelsOnly")
	allowScalars[contract.Pool]("ReclaimableBytes ReleasableBytes NoGPUServer NoGPUServerSince SliceBytes InteractiveReserveBytes CapacityBytes FreeBytes ReserveBytes Pressure OSWarning")
	allowScalars[contract.Reason]("By")
	allowScalars[contract.Refusal]("At Times After Room Tried Need ContentBytes Kept KeptAt Stopped")
	allowScalars[contract.RouteKey]("Variant")
	allowScalars[contract.RunTiming]("Duration Spread Samples")
	allowScalars[contract.RunningAttempt]("Variant Whole Cores Threads Expected StartedAt RunBeforeReport ForecastStart Launching Prepare Exited ExitedAt Stopping Inactive UnconfirmedCustody Resumable Backfill LastSave ReleaseBy Known Guessed Trial CanPause Paused CutOff")
	allowScalars[contract.Sample]("DiskAt DiskStale At MemoryStale LauncherPending Relieves FreeCPUs DarwinJobsTaken")
	allowScalars[contract.SetupDisk]("RestoreBytes Restore ArchiveBytes UnkeyedCache Copies Cache")
	allowScalars[contract.Sharing]("Alone AloneFaults Shared SharedFaults")
	allowScalars[contract.Sized]("Need")
	allowScalars[contract.Snapshot]("Now Usage BuildTiers")
	allowScalars[contract.Start]("ForecastStart BuildRoom Variant Whole Backfill Cores Expected WholePeaks Prepare")
	allowScalars[contract.Stop]("Save Grace Replacement")
	allowScalars[contract.TargetStagingEstimate]("Bytes")
	allowScalars[contract.UnsizedRun]("Start End RAM CPU Well Over")
	allowScalars[contract.Variant]("CompareTools Cards Shardable Exclusive CPUCores MinCPUCores MinHostBytes MinDeviceBytes FirstRunHost FirstRunDevice MinScratch Network Sidecars CPUFallback PlatformConflict")
}

func allowScalars[T any](fields string) {
	t := reflect.TypeFor[T]()
	if rules[t] == nil {
		rules[t] = map[string]stringsPolicy{}
	}
	for _, name := range strings.Fields(fields) {
		if _, ok := t.FieldByName(name); !ok {
			panic("invalid plan recording scalar field: " + t.Name() + "." + name)
		}
		policy := rules[t][name]
		policy.scalar = true
		rules[t][name] = policy
	}
}
