// Collective Fabric - command line interface.
#include "collectivefabric/runtime.hpp"
#include "collectivefabric/backend/reference_backend.hpp"
#include "collectivefabric/planner/planner.hpp"
#include "collectivefabric/reference/engine.hpp"
#include "collectivefabric/store.hpp"
#include "collectivefabric/explanation.hpp"
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>
#include <map>
#include <memory>
#include <optional>

using namespace collectivefabric;

static int usage() {
  printf("Collective Fabric CLI\n"
         "Usage: collective-fabric-cli <command> [args]\n"
         "Commands:\n"
         "  discover                probe host + synthetic topology\n"
         "  group-create <n>        build an n-rank group, print digest\n"
         "  plan <kind> <dt> <n>    select a plan, print factors\n"
         "  explain-plan <kind> <dt> <n>  detailed plan explanation\n"
         "  simulate                run synthetic topology scenarios\n"
         "  execute-reference <kind> <dt> <n>  run a reference collective\n"
         "  measure <kind> <dt> <n>  run and record a measurement\n"
         "  health                  show collective-path health\n"
         "  save <path>             persist state\n"
         "  recover <path>          load state, verify recovery freshness\n"
         "  benchmark <iters>       run completed-work benchmarks\n");
  return 1;
}

// A complete decimal number between 1 and `max`; nothing else is accepted.
static std::uint64_t count_of(const std::string& s, std::uint64_t fallback, std::uint64_t max) {
  if (s.empty()) return fallback;
  std::uint64_t v = 0;
  for (char c : s) {
    if (c < '0' || c > '9' || v > max) throw Error(ErrorCode::INVALID_ARGUMENT, "invalid number: " + s);
    v = v * 10 + static_cast<std::uint64_t>(c - '0');
  }
  if (v == 0 || v > max) throw Error(ErrorCode::INVALID_ARGUMENT, "number out of range: " + s);
  return v;
}
static CollectiveKind kind_of(const std::string& s) {
  const auto k = collective_kind_from_string(s);
  if (!k) throw Error(ErrorCode::INVALID_ARGUMENT, "unknown collective kind: " + s);
  return *k;
}
static Datatype datatype_of(const std::string& s) {
  const auto d = datatype_from_string(s);
  if (!d) throw Error(ErrorCode::INVALID_ARGUMENT, "unknown datatype: " + s);
  return *d;
}
static CollectiveDescriptor describe(CollectiveKind kind, Datatype dt, std::uint64_t elements) {
  CollectiveDescriptor d;
  d.group_id(CollectiveGroupId(1)).group_generation(GroupGeneration(1)).collective_generation(CollectiveGeneration(1));
  d.collective_id(CollectiveId(1)).policy_generation(PolicyGeneration(1)).datatype(dt);
  d.kind(kind).element_count(kind == CollectiveKind::BARRIER ? 0 : elements);
  const bool reduces = kind == CollectiveKind::REDUCE || kind == CollectiveKind::ALL_REDUCE || kind == CollectiveKind::REDUCE_SCATTER;
  d.reduction(reduces ? ReductionOp::SUM : ReductionOp::NONE);
  if (kind == CollectiveKind::REDUCE || kind == CollectiveKind::BROADCAST) d.root(RankId(0));
  return d;
}

int cmd_discover() {
  // The core library talks to no driver, so it states what it can observe and nothing else.
  printf("discover\n");
  printf("  logical_processors=%u provenance=MEASURED\n", std::thread::hardware_concurrency());
  printf("  gpu_count=UNKNOWN provenance=UNKNOWN (accelerators are discovered by the CUDA proof, test_cuda)\n");
  printf("  peer_capability=UNKNOWN\n");
  printf("  topology=in-process reference backend, no measured links\n");
  return 0;
}

int cmd_group_create(std::uint64_t n) {
  Runtime rt;
  auto backend = std::make_shared<ReferenceBackend>(BackendId(1), BackendGeneration(1));
  rt.register_backend(backend);
  Topology topo(TopologyGeneration(1)); topo.set_provenance(TopologyProvenance::SYNTHETIC);
  auto nd = topo.add_node("localhost"); auto dd = topo.add_device(nd, "dev", false, 0);
  rt.adopt_topology(topo);
  GroupBuilder gb(CollectiveGroupId(1), GroupGeneration(1));
  gb.membership_generation(MembershipGeneration(1)).topology_generation(TopologyGeneration(1));
  gb.lifecycle(GroupLifecycle::READY);
  for (std::uint64_t i = 0; i < n; ++i)
    gb.add_participant(ParticipantId(i + 1), WorkerId(i + 1), WorkerBootId(100 + i), nd, dd, BackendGeneration(1));
  auto g = gb.build();
  const auto& gg = rt.register_group(g);
  printf("group.id=1 generation=1 ranks=%zu lifecycle=%s\n", gg.rank_count(), std::string(group_lifecycle_to_string(gg.lifecycle())).c_str());
  printf("digest=%s\n", Sha256::to_hex(gg.digest()).c_str());
  printf("provenance=SYNTHETIC\n");
  return 0;
}

int cmd_plan(const std::string& kind, const std::string& dt, std::uint64_t n) {
  Runtime rt;
  auto backend = std::make_shared<ReferenceBackend>(BackendId(1), BackendGeneration(1));
  rt.register_backend(backend);
  Topology topo(TopologyGeneration(1)); topo.set_provenance(TopologyProvenance::SYNTHETIC);
  auto nd = topo.add_node("localhost"); auto dd = topo.add_device(nd, "dev", false, 0);
  rt.adopt_topology(topo);
  GroupBuilder gb(CollectiveGroupId(1), GroupGeneration(1));
  gb.membership_generation(MembershipGeneration(1)).topology_generation(TopologyGeneration(1));
  for (std::uint64_t i = 0; i < n; ++i) gb.add_participant(ParticipantId(i+1), WorkerId(i+1), WorkerBootId(100+i), nd, dd, BackendGeneration(1));
  auto g = gb.build(); rt.register_group(g);
  const CollectiveDescriptor d = describe(kind_of(kind), datatype_of(dt), 1024);
  d.validate();
  PlannerInput pin; pin.descriptor=&d; pin.group=&g; pin.topology=&topo; pin.backend=&backend->capabilities();
  Planner pl; try {
    auto plan = pl.plan(pin);
    printf("algorithm=%s\n", std::string(algorithm_to_string(plan.algorithm())).c_str());
    printf("expected_steps=%llu expected_byte_movement=%llu\n", (unsigned long long)plan.expected_steps(), (unsigned long long)plan.expected_byte_movement());
    for (auto& f : plan.factors()) printf("factor=%s value=%g (%s) :: %s\n", f.name.c_str(), f.value, f.unit.c_str(), f.reason.c_str());
    printf("explanation: %s\n", plan.explanation().empty() ? "(none)" : plan.explanation()[0].c_str());
    printf("provenance=DERIVED\n");
  } catch (const std::exception& e) { printf("plan rejected: %s\n", e.what()); return 1; }
  return 0;
}

// `n` elements of one datatype, all of the same value.
template <class T>
static void put(std::vector<std::uint8_t>& out, std::uint64_t n, int value) {
  const T v = static_cast<T>(value);
  for (std::uint64_t i = 0; i < n; ++i) {
    const auto* p = reinterpret_cast<const std::uint8_t*>(&v);
    out.insert(out.end(), p, p + sizeof(T));
  }
}
static std::vector<std::uint8_t> filled(Datatype dt, std::uint64_t n, int value) {
  std::vector<std::uint8_t> out;
  switch (dt) {
    case Datatype::INT32: put<std::int32_t>(out, n, value); break;
    case Datatype::UINT32: put<std::uint32_t>(out, n, value); break;
    case Datatype::INT64: put<std::int64_t>(out, n, value); break;
    case Datatype::FLOAT32: put<float>(out, n, value); break;
    case Datatype::FLOAT64: put<double>(out, n, value); break;
    case Datatype::BYTE: put<std::uint8_t>(out, n, value); break;
  }
  return out;
}

int cmd_execute(const std::string& kind, const std::string& dt, std::uint64_t n) {
  Runtime rt;
  auto backend = std::make_shared<ReferenceBackend>(BackendId(1), BackendGeneration(1));
  rt.register_backend(backend);
  Topology topo(TopologyGeneration(1)); topo.set_provenance(TopologyProvenance::SYNTHETIC);
  auto nd = topo.add_node("localhost"); auto d0 = topo.add_device(nd, "d0", false, 0); auto d1 = topo.add_device(nd, "d1", false, 0);
  rt.adopt_topology(topo);
  GroupBuilder gb(CollectiveGroupId(1), GroupGeneration(1));
  gb.membership_generation(MembershipGeneration(1)).topology_generation(TopologyGeneration(1)).lifecycle(GroupLifecycle::READY);
  gb.add_participant(ParticipantId(1), WorkerId(1), WorkerBootId(100), nd, d0, BackendGeneration(1));
  gb.add_participant(ParticipantId(2), WorkerId(2), WorkerBootId(200), nd, d1, BackendGeneration(1));
  auto g = gb.build(); rt.register_group(g);
  const CollectiveDescriptor d = describe(kind_of(kind), datatype_of(dt), n);
  auto eid = rt.create_collective(d);
  PlannerInput pin; pin.descriptor=&d; pin.group=&g; pin.topology=&topo; pin.backend=&backend->capabilities();
  rt.plan_collective(eid, pin); rt.reserve_collective(eid); rt.dispatch_collective(eid);
  // Rank 0 contributes ones, rank 1 twos; to scatter, a rank contributes one block per rank.
  const std::uint64_t elements = d.kind() == CollectiveKind::REDUCE_SCATTER ? d.element_count() * 2 : d.element_count();
  std::vector<std::vector<std::uint8_t>> inputs{filled(d.datatype(), elements, 1), filled(d.datatype(), elements, 2)};
  auto mid = rt.execute_collective(eid, inputs);
  if (mid.is_null()) {
    const auto why = rt.execution_failure(eid);
    printf("execute FAILED: %s\n", why ? why->narrative.c_str() : "no failure recorded");
    return 1;
  }
  const auto outs = rt.outputs(eid);
  // What every rank must hold, from the definition of the collective.
  std::vector<std::vector<std::uint8_t>> expected(2);
  switch (d.kind()) {
    case CollectiveKind::BARRIER: break;
    case CollectiveKind::BROADCAST: expected[0] = expected[1] = filled(d.datatype(), n, 1); break;
    case CollectiveKind::REDUCE: expected[0] = filled(d.datatype(), n, 3); break;
    case CollectiveKind::ALL_REDUCE:
    case CollectiveKind::REDUCE_SCATTER: expected[0] = expected[1] = filled(d.datatype(), n, 3); break;
    case CollectiveKind::ALL_GATHER: {
      expected[0] = filled(d.datatype(), n, 1);
      const auto second = filled(d.datatype(), n, 2);
      expected[0].insert(expected[0].end(), second.begin(), second.end());
      expected[1] = expected[0];
      break;
    }
  }
  const bool correct = outs == expected;
  printf("state=%s output_bytes=[%zu,%zu] result=%s\n", std::string(collective_state_to_string(rt.execution_state(eid))).c_str(),
         outs[0].size(), outs[1].size(), correct ? "CORRECT" : "WRONG");
  printf("measurement=%llu provenance=MEASURED freshness=CURRENT\n", (unsigned long long)mid.raw());
  const auto* m = rt.measurement(mid);
  if (m) printf("wall_time_us=%llu payload_bytes=%llu\n", (unsigned long long)m->wall_time_us, (unsigned long long)m->payload_bytes);
  return correct ? 0 : 1;
}

int cmd_save_recover(const std::string& path, bool recover) {
  Runtime rt;
  auto backend = std::make_shared<ReferenceBackend>(BackendId(1), BackendGeneration(1));
  rt.register_backend(backend);
  Topology topo(TopologyGeneration(1)); topo.set_provenance(TopologyProvenance::SYNTHETIC);
  auto nd = topo.add_node("localhost"); auto dd = topo.add_device(nd, "dev", false, 0);
  rt.adopt_topology(topo);
  GroupBuilder gb(CollectiveGroupId(1), GroupGeneration(1));
  gb.membership_generation(MembershipGeneration(1)).topology_generation(TopologyGeneration(1));
  gb.add_participant(ParticipantId(1), WorkerId(1), WorkerBootId(100), nd, dd, BackendGeneration(1));
  gb.add_participant(ParticipantId(2), WorkerId(2), WorkerBootId(200), nd, dd, BackendGeneration(1));
  rt.register_group(gb.build());
  CollectiveMeasurement m; m.id = MeasurementId(1); m.collective = CollectiveId(1); m.rank_count = 2; m.payload_bytes = 8;
  m.provenance = MeasurementProvenance::MEASURED; m.freshness = MeasurementFreshness::CURRENT; m.success = true;
  m.topology_generation = TopologyGeneration(1);
  rt.ingest_measurement(m);
  PersistentState st; st.epoch = CoordinatorEpoch(1); st.live_boot = WorkerBootId(100); st.saved_ns = clock::wall_ns();
  const auto* g = rt.find_group(CollectiveGroupId(1), GroupGeneration(1));
  PersistedGroup pg; pg.group_id = g->id(); pg.generation = g->generation(); pg.membership = g->membership_generation();
  pg.topology = g->topology_generation(); pg.health = g->health_generation(); pg.backend = g->backend_generation(); pg.lifecycle = g->lifecycle();
  for (const auto& p : g->participants()) { PersistedParticipant pp; pp.participant_id=p.id; pp.worker=p.worker; pp.boot=p.boot; pp.node=p.node; pp.device=p.device; pp.rank=p.rank; pp.backend_generation=p.backend_generation; pp.is_known=p.is_known; pg.participants.push_back(pp); }
  st.groups.push_back(pg);
  PersistedMeasurement pm; pm.id = m.id; pm.collective = m.collective; pm.group_generation = GroupGeneration(1); pm.measurement_generation = MeasurementGeneration(1); pm.provenance = MeasurementProvenance::MEASURED; pm.freshness = MeasurementFreshness::CURRENT; pm.success = true; pm.rank_count = 2; pm.payload_bytes = 8; pm.timestamp_ns = 1;
  st.measurements.push_back(pm);
  if (!recover) {
    auto res = Store::save(path, st);
    printf("saved bytes=%llu digest=%s\n", (unsigned long long)res.bytes, Sha256::to_hex(res.digest).c_str());
  } else {
    const auto [stored, res] = Store::load(path);
    (void)res;
    const PersistentState loaded = Store::recovered(stored);
    bool revalidate = true;
    printf("loaded groups=%zu measurements=%zu\n", loaded.groups.size(), loaded.measurements.size());
    for (auto& pm2 : loaded.measurements) {
      printf("measurement freshness=%s\n", std::string(measurement_freshness_to_string(pm2.freshness)).c_str());
      revalidate = revalidate && pm2.freshness == MeasurementFreshness::REVALIDATION_REQUIRED;
    }
    printf("recovery: epoch %llu -> %llu, live authority %s\n", (unsigned long long)stored.epoch.value(),
           (unsigned long long)loaded.epoch.value(), loaded.live_boot.is_null() ? "cleared" : "KEPT");
    return revalidate && loaded.live_boot.is_null() ? 0 : 1;
  }
  return 0;
}

// A synthetic host set: every device linked with every other one (or only with its neighbours).
struct World {
  Topology topo{TopologyGeneration(1)};
  std::vector<NodeId> nodes;
  std::vector<DeviceId> devices;
};
static World world(int nodes, int per_node, LinkClass cls, std::optional<std::uint64_t> bandwidth,
                   std::optional<std::uint64_t> latency, bool ring = false) {
  World w;
  w.topo.set_provenance(TopologyProvenance::SYNTHETIC);
  for (int n = 0; n < nodes; ++n) {
    w.nodes.push_back(w.topo.add_node("node" + std::to_string(n)));
    for (int g = 0; g < per_node; ++g) w.devices.push_back(w.topo.add_device(w.nodes.back(), "gpu" + std::to_string(g), true, 120));
  }
  for (std::size_t a = 0; a < w.devices.size(); ++a)
    for (std::size_t b = a + 1; b < w.devices.size(); ++b) {
      if (ring && b != a + 1 && !(a == 0 && b + 1 == w.devices.size())) continue;
      TopologyLink l;
      l.source_device = w.devices[a]; l.dest_device = w.devices[b];
      l.source_node = *w.topo.node_of(l.source_device); l.dest_node = *w.topo.node_of(l.dest_device);
      l.link_class = l.source_node == l.dest_node ? cls : LinkClass::NETWORK;
      l.nominal.bandwidth_bytes_per_sec = bandwidth; l.nominal.latency_ns = latency;
      l.provenance = ProvenanceKind::SYNTHETIC;
      w.topo.add_link(l);
    }
  return w;
}
static CollectiveGroup group_of(const World& w, std::uint64_t generation = 1) {
  GroupBuilder gb(CollectiveGroupId(1), GroupGeneration(generation));
  gb.membership_generation(MembershipGeneration(generation)).topology_generation(w.topo.generation()).lifecycle(GroupLifecycle::READY);
  for (std::size_t i = 0; i < w.devices.size(); ++i)
    gb.add_participant(ParticipantId(i + 1), WorkerId(i + 1), WorkerBootId(100 * generation + i), *w.topo.node_of(w.devices[i]),
                       w.devices[i], BackendGeneration(1), RankId(i));
  return gb.build();
}
static CollectivePlan plan_in(const World& w, std::uint64_t elements, HealthState health = HealthState::HEALTHY,
                              BackendId requested = BackendId{}) {
  const auto caps = reference_backend_capabilities(BackendId(1), BackendGeneration(1));
  const auto g = group_of(w);
  auto d = describe(CollectiveKind::ALL_REDUCE, Datatype::FLOAT32, elements);
  d.requested_backend(requested);
  PlannerInput pin; pin.descriptor = &d; pin.group = &g; pin.topology = &w.topo; pin.backend = &caps;
  pin.path_health = health; pin.path_health_generation = HealthGeneration(1);
  // The slowest link bounds the collective; what is unknown stays unknown.
  for (const auto& l : w.topo.links()) {
    const auto bw = l.nominal.bandwidth_bytes_per_sec, lat = l.nominal.latency_ns;
    if (bw) pin.measured_bandwidth_bytes_per_sec = std::min(*bw, pin.measured_bandwidth_bytes_per_sec.value_or(*bw));
    if (lat) pin.measured_latency_ns = std::max(*lat, pin.measured_latency_ns.value_or(*lat));
  }
  return Planner{}.plan(pin);
}
static std::string summary(const CollectivePlan& p) {
  return "algorithm=" + std::string(algorithm_to_string(p.algorithm())) + " steps=" + std::to_string(p.expected_steps()) +
         " byte_movement=" + std::to_string(p.expected_byte_movement());
}
template <class Fn>
static std::string refusal(Fn&& fn) {  // the reason of a refusal; empty when nothing was refused
  try { fn(); } catch (const Error& e) { return e.what(); }
  return {};
}

int cmd_simulate() {
  constexpr std::uint64_t GB = 1000000000ull;
  constexpr std::uint64_t M = 1u << 20;
  const auto pair = world(1, 2, LinkClass::NVLINK_CLASS, 100 * GB, 500);
  int failed = 0;
  const auto report = [&](const char* name, bool expected, const std::string& outcome) {
    printf("scenario=%s %s %s provenance=SYNTHETIC\n", name, expected ? "OK" : "UNEXPECTED", outcome.c_str());
    if (!expected) ++failed;
  };
  const auto planned = [&](const char* name, const World& w, std::uint64_t elements, HealthState health = HealthState::HEALTHY) {
    const auto p = plan_in(w, elements, health);
    report(name, p.algorithm() != Algorithm::UNKNOWN && p.rank_order().size() == w.devices.size(), summary(p));
  };
  planned("two_gpus_direct_high_bw", pair, M);
  planned("four_gpus_ring", world(1, 4, LinkClass::NVLINK_CLASS, 50 * GB, 700, true), M);
  planned("four_gpus_switch_shared", world(1, 4, LinkClass::PCIE, 32 * GB, 1500), M);
  planned("two_node_two_gpu", world(2, 2, LinkClass::PCIE, 12 * GB, 5000), M);
  {
    auto w = world(1, 3, LinkClass::PCIE, 32 * GB, 1500);
    TopologyLink slow = w.topo.links().front();
    slow.nominal.bandwidth_bytes_per_sec = 4 * GB;
    w.topo.add_link(slow);
    planned("asymmetric_link_bw", w, M);
  }
  planned("degraded_link", pair, M, HealthState::DEGRADED);
  planned("shared_link_contention", world(1, 4, LinkClass::PCIE, 8 * GB, 1500), M);
  {
    const auto p = plan_in(world(1, 2, LinkClass::UNKNOWN, std::nullopt, std::nullopt), M);
    bool unknown = false;
    for (const auto& f : p.factors()) unknown = unknown || (f.name == "measured_bandwidth_bytes_per_sec" && f.unit == "unknown");
    report("unknown_link_capability", unknown, summary(p) + " bandwidth=UNKNOWN");
  }
  {
    const auto why = refusal([&] { (void)plan_in(pair, M, HealthState::HEALTHY, BackendId(2)); });
    report("required_backend_unavailable", !why.empty(), "rejected: " + why);
  }
  {
    const auto w = world(1, 8, LinkClass::PCIE, 32 * GB, 50000);
    const auto small = plan_in(w, 1), large = plan_in(w, 64 * M);
    report("small_message_latency", small.expected_steps() <= large.expected_steps(), summary(small));
    report("large_message_bandwidth", large.expected_byte_movement() / (64 * M) <= small.expected_byte_movement(), summary(large));
  }
  {
    Runtime rt;
    auto backend = std::make_shared<ReferenceBackend>(BackendId(1), BackendGeneration(1));
    rt.register_backend(backend);
    rt.register_group(group_of(pair));
    rt.adopt_topology(Topology(TopologyGeneration(2)));
    const auto d = describe(CollectiveKind::ALL_REDUCE, Datatype::FLOAT32, 4);
    const auto e = rt.create_collective(d);
    PlannerInput pin; pin.topology = &pair.topo; pin.backend = &backend->capabilities();
    const auto why = refusal([&] { (void)rt.plan_collective(e, pin); });
    report("topology_generation_rollover", !why.empty() && rt.execution_state(e) == CollectiveState::CREATED, "rejected: " + why);
  }
  {
    Runtime rt;
    HealthRecord h; h.state = HealthState::HEALTHY; h.generation = HealthGeneration(2);
    rt.update_health(h);
    h.generation = HealthGeneration(1); h.state = HealthState::UNHEALTHY;
    const auto why = refusal([&] { rt.update_health(h); });
    report("stale_health_generation", !why.empty() && rt.path_health() == HealthState::HEALTHY, "rejected: " + why);
  }
  {
    const auto a = plan_in(pair, M), b = plan_in(pair, M);
    report("deterministic_identical_state", explain_plan(a) == explain_plan(b), summary(a));
  }
  {
    Runtime rt;
    rt.register_group(group_of(pair, 1));
    const auto e = rt.create_collective(describe(CollectiveKind::ALL_REDUCE, Datatype::FLOAT32, 4));
    rt.register_group(group_of(pair, 2));
    const auto f = rt.execution_failure(e);
    report("participant_failure_reconfiguration", f && f->reconfiguration_required && rt.execution_state(e) == CollectiveState::FAILED,
           "old collective: " + (f ? f->narrative : std::string("still open")));
  }
  printf("simulate: 15 synthetic scenarios, %d unexpected\n", failed);
  return failed == 0 ? 0 : 1;
}

int cmd_health() {
  printf("health=UNKNOWN\n");  // no evidence yet
  printf("explanation: no collective-path failure evidence observed\n");
  return 0;
}

int cmd_benchmark(std::uint64_t iters) {
  const auto w = world(1, 4, LinkClass::PCIE, 32000000000ull, 1500);
  const auto rate = [&](const char* name, auto&& op) {
    const auto t0 = clock::steady_ns();
    for (std::uint64_t i = 0; i < iters; ++i) op();
    const double seconds = static_cast<double>(std::max<std::uint64_t>(1, clock::steady_ns() - t0)) / 1e9;
    printf("  %s_ops_per_sec=%.0f\n", name, static_cast<double>(iters) / seconds);
  };
  std::size_t used = 0;
  printf("benchmark completed-work iterations=%llu\n", (unsigned long long)iters);
  rate("group_construction", [&] { used += group_of(w).rank_count(); });
  rate("plan_selection", [&] { used += plan_in(w, 1024).expected_steps(); });
  printf("provenance=MEASURED (consumed=%zu)\n", used);
  return 0;
}

int main(int argc, char** argv) {
  if (argc < 2) { usage(); return 0; }
  std::string cmd = argv[1];
  auto args = [&](int i) -> std::string { return (i < argc) ? std::string(argv[i]) : ""; };
  try {
    if (cmd == "discover") return cmd_discover();
    if (cmd == "group-create") return cmd_group_create(count_of(args(2), 4, 4096));
    if ((cmd == "plan" || cmd == "explain-plan") && argc >= 4) return cmd_plan(args(2), args(3), count_of(args(4), 4, 4096));
    if ((cmd == "execute-reference" || cmd == "measure") && argc >= 4) return cmd_execute(args(2), args(3), count_of(args(4), 4, 1u << 24));
    if (cmd == "simulate") return cmd_simulate();
    if (cmd == "health") return cmd_health();
    if (cmd == "save") return cmd_save_recover(args(2).empty() ? "state.bin" : args(2), false);
    if (cmd == "recover" || cmd == "replay") return cmd_save_recover(args(2).empty() ? "state.bin" : args(2), true);
    if (cmd == "benchmark") return cmd_benchmark(count_of(args(2), 1000, 10000000));
  } catch (const std::exception& e) {
    printf("error: %s\n", e.what());
    return 1;
  }
  return usage();
}
