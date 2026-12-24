package command

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

var clientRoutes = map[string]Op{
	contract.RouteSubmit: Submit, contract.RouteSubmitNotify: SubmitNotify,
	contract.RouteReplicas: Replicas, contract.RouteQueueReplicas: QueueReplicas,
	contract.RouteAttachNotify: AttachNotify, contract.RoutePriority: Reprioritize, contract.RoutePause: Pause, contract.RouteResume: Resume,
	contract.RouteCancel: Cancel, contract.RouteCancelKey: CancelKey, contract.RouteWithdrawReplica: WithdrawReplica,
	contract.RouteReceiver: SetReceiver, contract.RouteExtensionAdd: AddExtension,
	contract.RouteHostOff: SetHostOff, contract.RoutePolicySet: SetPolicy,
	contract.RouteParityAdd: SetParity, contract.RouteParityDel: RemoveParity,
	contract.RouteCheckin: Checkin, contract.RouteComplete: Complete,
	contract.RoutePipelinePull: PipelinePull, contract.RoutePipelineSettle: PipelineSettle,
	contract.RouteCheckpoint: PublishCheckpoint, contract.RouteLogBatch: AppendLogs,
	contract.RouteEvidence: WorkerInventory, contract.RouteSleep: Sleep, contract.RouteLeave: Leave,
}

// Check the registration sites independently of queueAuthority. A second
// route to an existing method or a new store hook must also get a producer.
// Keep the registration syntax deliberately narrow and fail on new forms.
func TestCommandProducers(t *testing.T) {
	expected := map[string]int{}
	for pattern := range clientRoutes {
		expected[pattern]++
	}
	for _, pattern := range []string{
		contract.RouteInvite, contract.RouteRedeem, contract.RouteReleaseSet,
		// Join-code claims consume their invite through the queue's
		// SetSetting, which orders the write like any other setting.
		contract.RouteClaim,
		// Asking for a check submits an ordinary job, and withdrawing records a
		// verdict; asked again, it answers with the check under way.
		contract.RouteCheck,
		contract.RouteBlob, contract.RouteResumeFile, contract.RoutePreflight, contract.RouteUploads, wheelRoute,
		// Read-only routes and submux mounts.
		contract.RouteLaunch, contract.RoutePrefetch, contract.RouteDetails, contract.RouteDemand, contract.RouteConfirmDemand,
		contract.RoutePing, contract.RouteJob, contract.RouteJobLedger, contract.RouteJobLogs,
		contract.RouteWait, contract.RouteCheckinHint, contract.RouteStatus, contract.RouteHealth, contract.RouteStatusPage, contract.RouteWatch,
		contract.RouteIdleRelease, contract.RouteResolve, contract.RoutePortability, contract.RouteExtensionGet, contract.RouteExtensions,
		contract.RouteHostState, contract.RoutePolicyGet, contract.RouteParityList,
		contract.RouteInputClaim, contract.RouteRelease, contract.RouteArtifact,
		"GET /api/files/project-wheels/{scope}/{hash}",
		// Feedback writes only the storage host's private inbox.
		contract.RouteFeedback,
		// Store-local cache records: a lost environment image record is a miss.
		contract.RouteEnvironmentImagePut, contract.RouteEnvironmentImage,
		"/api/files/", "/api/invites", "/api/invites/", "/api/fleet/", "/api/dev/",
		// The content location index is soft state in memory beside the
		// store; reports and reads never reach the queue's commands.
		contract.RouteHoldings, "GET /api/files/holdings", contract.RouteHolders, contract.RouteSuspects, contract.RouteLeaving,
		// Which machines lend their tools is soft state in memory too.
		contract.RouteBody, contract.RouteDonor,
		// Chunk lists are cut from stored bytes, by the store and by peers.
		contract.RouteBlobChunks, contract.RouteBlobChunks,
		// Attaching stores keys as settings and detaching leaves for the
		// machine, both through the queue's own commands.
		"/api/attach/", "POST /api/attach/knock", "POST /api/attach/pair", "GET /api/attach/self", "DELETE /api/attach/self",
		"GET /api/attach/pending", "POST /api/attach/approve", "POST /api/attach/remove",
		// The pasted line only reads: the script, the program and the hub's
		// key. Each is mounted by the API and served by install.
		"GET /attach", "GET /attach/myce", "GET /api/attach/door",
		"GET /attach", "GET /attach/myce", "GET /api/attach/door",
		// A worker's peer server serves its own cache, outside the queue.
		contract.RouteBlob,
	} {
		expected[pattern]++
	}
	// OnExpired reads ordered state. WithPeerToken only configures authentication.
	hooks := map[string]Op{"OnStored": FileStored, "OnReused": FileReused, "OnCapacityRefused": RecordStoreRefusal, "OnExpired": 0, "WithPeerToken": 0}
	// Count each call once, including branches that reach the same hook
	// through a shared helper. A new caller or an extra call fails closed.
	sites := map[string]bool{
		"serveBlob.reused": true, "relayBlob.reused": true, "Put.stored": true, "place.stored": true,
		"putVerified.place": true, "finishUpload.place": true,
		"create.finishUpload": true, "patch.finishUpload": true,
		"create.createUpload": true, "serveProjectWheel.putProjectWheel": true,
		"admitRequest.refused": true, "reserve.refused": true,
		"servePreflight.admitRequest/preflight": true,
		"putVerified.reserve/upload":            true, "createUpload.reserve/upload": true,
		// The NAS copier: a wheel the queue's disk lost, and a file the
		// restored database has no row for.
		"returnWheel.putProjectWheel": true, "adopt.stored": true,
		"putProjectWheel.reserve/upload": true, "restoreUpload.reserve/upload_restore": true,
		"repairCheckpoint.reserve/checkpoint repair": true,
	}
	set := token.NewFileSet()
	names := map[string]string{}
	var sources []*ast.File
	for _, pkg := range []string{"contract", "api", "files", "install"} {
		paths, err := filepath.Glob("../../" + pkg + "/*.go")
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range paths {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(set, path, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, decl := range f.Decls {
				group, ok := decl.(*ast.GenDecl)
				if !ok || group.Tok != token.CONST {
					continue
				}
				for _, spec := range group.Specs {
					value := spec.(*ast.ValueSpec)
					if len(value.Values) != 1 {
						continue
					}
					literal, ok := value.Values[0].(*ast.BasicLit)
					if ok && literal.Kind == token.STRING {
						names[pkg+"."+value.Names[0].Name], err = strconv.Unquote(literal.Value)
						if err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			if pkg != "contract" {
				sources = append(sources, f)
			}
		}
	}
	for _, f := range sources {
		pkg := f.Name.Name
		var caller string
		ast.Inspect(f, func(node ast.Node) bool {
			if fn, ok := node.(*ast.FuncDecl); ok {
				caller = fn.Name.Name
				if pkg == "files" && fn.Type.Results != nil && types.ExprString(fn.Type.Results.List[0].Type) == "StoreOption" {
					if _, classified := hooks[caller]; !classified {
						t.Errorf("unclassified file callback %s", caller)
					}
					delete(hooks, caller)
				}
			}
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if pkg == "files" {
				site := caller + "." + sel.Sel.Name
				switch sel.Sel.Name {
				case "reserve", "admitRequest":
					if len(call.Args) != 2 {
						return true
					} // Stager and sweeper
					site += "/" + routeLiteral(t, pkg, names, call.Args[1])
				case "stored":
					if len(call.Args) != 1 {
						return true
					} // transfer.stored
				case "reused", "refused", "place", "finishUpload", "createUpload", "putProjectWheel":
				default:
					site = ""
				}
				if site != "" {
					if !sites[site] {
						t.Errorf("%s: unclassified callback site %s", set.Position(call.Pos()), site)
					}
					delete(sites, site)
				}
			}
			if sel.Sel.Name != "HandleFunc" && sel.Sel.Name != "Handle" && sel.Sel.Name != "advice" {
				return true
			}
			// advice registers its parameter. Count both concrete callers.
			if types.ExprString(call.Fun) == "s.mux.HandleFunc" && types.ExprString(call.Args[0]) == "route" {
				return true
			}
			pattern := routeLiteral(t, pkg, names, call.Args[0])
			if expected[pattern] == 0 {
				t.Errorf("%s: unclassified HTTP origin %q", set.Position(call.Pos()), pattern)
			}
			if expected[pattern]--; expected[pattern] <= 0 {
				delete(expected, pattern)
			}
			return true
		})
	}
	if len(expected) != 0 || len(hooks) != 0 || len(sites) != 0 {
		t.Fatalf("stale origin inventory: %v %v %v", expected, hooks, sites)
	}
}

func routeLiteral(t *testing.T, pkg string, names map[string]string, expr ast.Expr) string {
	t.Helper()
	switch v := expr.(type) {
	case *ast.BasicLit:
		value, err := strconv.Unquote(v.Value)
		if err != nil {
			t.Fatal(err)
		}
		return value
	case *ast.BinaryExpr:
		if v.Op == token.ADD {
			return routeLiteral(t, pkg, names, v.X) + routeLiteral(t, pkg, names, v.Y)
		}
	case *ast.Ident:
		return names[pkg+"."+v.Name]
	case *ast.SelectorExpr:
		return names[types.ExprString(v)]
	}
	t.Fatalf("unrecognized route registration %s", types.ExprString(expr))
	return ""
}
