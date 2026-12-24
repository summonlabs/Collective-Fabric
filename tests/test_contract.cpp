// Collective Fabric - contract tests: what the runtime publishes, which group, topology and backend
// a collective is bound to, what planning requires, and what recovery takes over.
// Runs every case, or one with `--only <case>`.
#include "collectivefabric/backend/reference_backend.hpp"
#include "collectivefabric/runtime.hpp"
#include "collectivefabric/store.hpp"
#include "test_util.hpp"

#include <atomic>
#include <cstring>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

using namespace collectivefabric;

namespace {

struct Fixture {
  Runtime rt;
  std::shared_ptr<ReferenceBackend> backend = std::make_shared<ReferenceBackend>(BackendId(1), BackendGeneration(1));
  Topology topo{TopologyGeneration(1)};
  NodeId node;
  DeviceId d0, d1;

  Fixture() {
    rt.register_backend(backend);
    topo.set_provenance(TopologyProvenance::SYNTHETIC);
    node = topo.add_node("n");
    d0 = topo.add_device(node, "d0");
    d1 = topo.add_device(node, "d1");
    rt.adopt_topology(topo);
    rt.register_group(group(1));
  }
  GroupBuilder builder(std::uint64_t generation) const {
    GroupBuilder gb(CollectiveGroupId(1), GroupGeneration(generation));
    gb.membership_generation(MembershipGeneration(generation)).lifecycle(GroupLifecycle::READY);
    return gb;
  }
  CollectiveGroup group(std::uint64_t generation) const {
    auto gb = builder(generation);
    gb.add_participant(ParticipantId(1), WorkerId(1), WorkerBootId(100), node, d0, BackendGeneration(1), RankId(0));
    gb.add_participant(ParticipantId(2), WorkerId(2), WorkerBootId(200 + generation), node, d1, BackendGeneration(1), RankId(1));
    return gb.build();
  }
  static CollectiveDescriptor describe(CollectiveKind kind, ReductionOp op, Datatype dt, std::uint64_t n) {
    CollectiveDescriptor d;
    d.group_id(CollectiveGroupId(1)).group_generation(GroupGeneration(1)).collective_generation(CollectiveGeneration(1));
    d.collective_id(CollectiveId(1)).kind(kind).reduction(op).datatype(dt).element_count(n);
    return d;
  }
  static CollectiveDescriptor sum(std::uint64_t n = 4) { return describe(CollectiveKind::ALL_REDUCE, ReductionOp::SUM, Datatype::FLOAT32, n); }
  PlannerInput input() const {
    PlannerInput pin;
    pin.group = rt.find_group(CollectiveGroupId(1), GroupGeneration(1));
    pin.topology = &topo;
    pin.backend = &backend->capabilities();
    return pin;
  }
  ExecutionId launch(const CollectiveDescriptor& d) {
    const auto e = rt.create_collective(d);
    rt.plan_collective(e, input());
    rt.reserve_collective(e);
    rt.dispatch_collective(e);
    return e;
  }
};

template <class T>
std::vector<std::uint8_t> bytes(const std::vector<T>& v) {
  const auto* p = reinterpret_cast<const std::uint8_t*>(v.data());
  return std::vector<std::uint8_t>(p, p + v.size() * sizeof(T));
}
using I64 = std::vector<std::int64_t>;

void every_kind_runs_through_the_runtime() {
  Fixture f;
  const auto run = [&](CollectiveDescriptor d, const I64& a, const I64& b) {
    const auto e = f.launch(d);
    CF_CHECK(!f.rt.execute_collective(e, {bytes(a), bytes(b)}).is_null());
    CF_CHECK(f.rt.execution_state(e) == CollectiveState::SUCCEEDED);
    auto out = f.rt.outputs(e);
    out.resize(2);
    return out;
  };
  const auto none = ReductionOp::NONE;
  auto gathered = run(Fixture::describe(CollectiveKind::ALL_GATHER, none, Datatype::INT64, 2), {5, 6}, {7, 8});
  CF_CHECK(gathered[0] == bytes(I64{5, 6, 7, 8}) && gathered[1] == gathered[0]);
  auto scattered = run(Fixture::describe(CollectiveKind::REDUCE_SCATTER, ReductionOp::SUM, Datatype::INT64, 1), {1, 2}, {10, 20});
  CF_CHECK(scattered[0] == bytes(I64{11}) && scattered[1] == bytes(I64{22}));
  auto sent = run(Fixture::describe(CollectiveKind::BROADCAST, none, Datatype::INT64, 1).root(RankId(1)), {1}, {9});
  CF_CHECK(sent[0] == bytes(I64{9}) && sent[1] == sent[0]);
  auto barrier = run(Fixture::describe(CollectiveKind::BARRIER, none, Datatype::BYTE, 0), {}, {});
  CF_CHECK(barrier[0].empty() && barrier[1].empty());
  const auto s = f.rt.accounting().snapshot();
  CF_CHECK(s.reserved_bytes == 0 && s.active_collectives == 0 && s.active_rank_contributions == 0);
}

// The collective is aborted while its engine runs. Whatever the engine returns afterwards, the
// abort stands and nothing is published.
void aborted_while_running_publishes_nothing() {
  Fixture f;
  const std::uint64_t n = 8u << 20;
  const std::vector<std::vector<std::uint8_t>> inputs(2, std::vector<std::uint8_t>(n * 4));
  bool hit = false;
  for (int attempt = 0; attempt < 20 && !hit; ++attempt) {
    const auto e = f.launch(Fixture::sum(n));
    const auto before = f.rt.measurement_count();
    const auto completed = f.rt.accounting().snapshot().completed_bytes;
    MeasurementId result;
    std::thread runner([&] { result = f.rt.execute_collective(e, inputs); });
    while (f.rt.execution_state(e) == CollectiveState::DISPATCHED) std::this_thread::yield();
    try { f.rt.abort_collective(e); hit = true; } catch (const Error&) {} // finished before the abort
    runner.join();
    if (!hit) continue;
    CF_CHECK(result.is_null());
    CF_CHECK(f.rt.execution_state(e) == CollectiveState::ABORTED);
    CF_CHECK(f.rt.outputs(e).empty());
    CF_CHECK(f.rt.measurement_count() == before);
    CF_CHECK(f.rt.accounting().snapshot().completed_bytes == completed);
  }
  CF_CHECK(hit);
}

void newer_group_ends_the_older_one() {
  Fixture f;
  const auto open = f.launch(Fixture::sum());
  CF_CHECK_NO_THROW(f.rt.complete_rank(open, RankId(0)));
  f.rt.register_group(f.group(2));
  CF_CHECK(f.rt.execution_state(open) == CollectiveState::FAILED);
  const auto why = f.rt.execution_failure(open);
  CF_CHECK(why && why->class_ == FailureClass::RECONFIGURATION_REQUIRED && why->reconfiguration_required);
  CF_CHECK_THROWS(f.rt.complete_rank(open, RankId(1)));     // a late completion
  CF_CHECK_THROWS(f.rt.create_collective(Fixture::sum()));  // on the superseded generation
  CF_CHECK_NO_THROW(f.rt.create_collective(Fixture::sum().group_generation(GroupGeneration(2))));
  const auto s = f.rt.accounting().snapshot();
  CF_CHECK(s.reserved_bytes == 0 && s.active_collectives == 0 && s.active_rank_contributions == 0);
  CF_CHECK(s.reconfigurations == 1);
  // The surviving incarnation is found in the newest generation.
  const auto* g = f.rt.find_group_by_boot(CollectiveGroupId(1), WorkerBootId(100));
  CF_CHECK(g && g->generation() == GroupGeneration(2));
}

void refused_plan_does_not_advance() {
  Fixture f;
  const auto e = f.rt.create_collective(Fixture::sum().requested_backend(BackendId(9)));
  CF_CHECK_THROWS(f.rt.plan_collective(e, f.input()));
  CF_CHECK(f.rt.execution_state(e) == CollectiveState::CREATED);
  CF_CHECK_THROWS(f.rt.reserve_collective(e));
}

void planner_input_belongs_to_the_collective() {
  Fixture f;
  const auto e = f.rt.create_collective(Fixture::sum());
  auto foreign = f.input();
  const auto other = f.group(5);
  foreign.group = &other;
  CF_CHECK_THROWS(f.rt.plan_collective(e, foreign));
  auto unknown = f.input();
  const auto caps = reference_backend_capabilities(BackendId(9), BackendGeneration(1));
  unknown.backend = &caps;
  CF_CHECK_THROWS(f.rt.plan_collective(e, unknown));
  Topology newer(TopologyGeneration(2));
  newer.add_node("n");
  f.rt.adopt_topology(newer);
  CF_CHECK_THROWS(f.rt.plan_collective(e, f.input())); // made on the topology before
  CF_CHECK(f.rt.execution_state(e) == CollectiveState::CREATED);
  // The observed path health is part of the plan, with its own generation.
  HealthRecord h;
  h.state = HealthState::DEGRADED;
  h.generation = HealthGeneration(7);
  f.rt.update_health(h);
  auto now = f.input();
  now.topology = &newer;
  CF_CHECK(f.rt.plan_collective(e, now).health_generation() == HealthGeneration(7));
}

void planner_meets_every_requirement() {
  Fixture f;
  auto caps = reference_backend_capabilities(BackendId(1), BackendGeneration(1));
  const auto plan = [&](const CollectiveDescriptor& d) {
    auto pin = f.input();
    pin.descriptor = &d;
    pin.backend = &caps;
    return Planner{}.plan(pin);
  };
  auto rdma = Fixture::sum();
  rdma.add_constraint(TransportClass::RDMA);
  CF_CHECK_THROWS(plan(rdma));
  caps.supported_transport_classes.push_back(TransportClass::RDMA);
  CF_CHECK(plan(rdma).transport() == TransportClass::RDMA);
  auto device_out = Fixture::sum();
  device_out.output_placement(BufferPlacement::DEVICE);
  CF_CHECK_THROWS(plan(device_out));
  caps.supports_device_buffers = true;
  CF_CHECK_NO_THROW(plan(device_out));
  auto device_in = Fixture::sum();
  device_in.input_placement(BufferPlacement::DEVICE);
  CF_CHECK_NO_THROW(plan(device_in));
  auto in_place = Fixture::sum();
  in_place.in_place(InPlace::IN_PLACE);
  CF_CHECK(!plan(in_place).overlap_eligible());
  caps.supports_in_place = false;
  CF_CHECK_THROWS(plan(in_place));
}

void groups_are_unambiguous() {
  Fixture f;
  const auto add = [&](GroupBuilder& gb, std::uint64_t id, std::uint64_t worker, std::uint64_t boot) {
    gb.add_participant(ParticipantId(id), WorkerId(worker), WorkerBootId(boot), f.node, f.d0, BackendGeneration(1));
  };
  auto two_boots = f.builder(3);
  add(two_boots, 1, 1, 100); add(two_boots, 2, 1, 101);
  CF_CHECK_THROWS(two_boots.build());
  auto shared_boot = f.builder(3);
  add(shared_boot, 1, 1, 100); add(shared_boot, 2, 2, 100);
  CF_CHECK_THROWS(shared_boot.build());
  auto no_id = f.builder(3);
  add(no_id, 0, 1, 100);
  CF_CHECK_THROWS(no_id.build());
  auto mixed = f.builder(3);
  mixed.add_participant(ParticipantId(9), WorkerId(1), WorkerBootId(100), f.node, f.d0, BackendGeneration(1), RankId(0));
  add(mixed, 1, 2, 200); // would take rank 0 from the participant it was given to
  CF_CHECK_THROWS(mixed.build());
}

void group_lifecycle_is_guarded() {
  Fixture f;
  auto g = f.group(2);
  CF_CHECK_THROWS(g.set_lifecycle(GroupLifecycle::CREATING));
  CF_CHECK(g.lifecycle() == GroupLifecycle::READY);
  CF_CHECK_NO_THROW(g.set_lifecycle(GroupLifecycle::RETIRED));
  CF_CHECK_THROWS(g.set_lifecycle(GroupLifecycle::READY));
  f.rt.register_group(g);
  CF_CHECK_THROWS(f.rt.create_collective(Fixture::sum().group_generation(GroupGeneration(2))));
}

void impossible_collectives_are_refused() {
  Fixture f;
  CF_CHECK_THROWS(f.rt.create_collective(Fixture::describe(CollectiveKind::BROADCAST, ReductionOp::NONE, Datatype::INT32, 1).root(RankId(2))));
  CF_CHECK_THROWS(Fixture::describe(CollectiveKind::ALL_REDUCE, ReductionOp::SUM, Datatype::BYTE, 4).validate());
  CF_CHECK_THROWS(Fixture::describe(CollectiveKind::ALL_GATHER, ReductionOp::SUM, Datatype::INT32, 4).validate());
  CF_CHECK_THROWS(Fixture::describe(static_cast<CollectiveKind>(77), ReductionOp::NONE, Datatype::INT32, 4).validate());
  const auto a = bytes(I64{1}), b = bytes(I64{2});
  const std::vector<ReferenceEngine::Span> in{{a.data(), a.size()}, {b.data(), b.size()}};
  std::vector<std::vector<std::uint8_t>> out;
  CF_CHECK_THROWS(ReferenceEngine::execute(CollectiveKind::ALL_REDUCE, ReductionOp::NONE, Datatype::INT64, 1, 0, 2, in, out));
  // One input too many is as wrong as one too few.
  const auto e = f.launch(Fixture::describe(CollectiveKind::ALL_REDUCE, ReductionOp::SUM, Datatype::INT64, 1));
  CF_CHECK(f.rt.execute_collective(e, {a, b, a}).is_null());
  const auto why = f.rt.execution_failure(e);
  CF_CHECK(why && why->class_ == FailureClass::VALIDATION && !why->side_effects_may_have_occurred && !why->attempt.is_null());
}

void measurements_are_never_overwritten_by_older_ones() {
  Fixture f;
  CollectiveMeasurement m;
  CF_CHECK_THROWS(f.rt.ingest_measurement(m)); // no id
  for (std::uint64_t id = 1; id <= 40; ++id) {
    m.id = MeasurementId(id);
    m.measurement_generation = MeasurementGeneration(2);
    m.payload_bytes = 77;
    f.rt.ingest_measurement(m);
  }
  m.id = MeasurementId(1);
  m.measurement_generation = MeasurementGeneration(1);
  m.payload_bytes = 1;
  CF_CHECK_THROWS(f.rt.ingest_measurement(m));
  CF_CHECK(f.rt.measurement(MeasurementId(1))->payload_bytes == 77);
  // The runtime's own measurement takes an id that is free.
  const auto e = f.launch(Fixture::sum(1));
  const std::vector<float> one{1.0f};
  const auto mine = f.rt.execute_collective(e, {bytes(one), bytes(one)});
  CF_CHECK(!mine.is_null());
  CF_CHECK(f.rt.measurement_count() == 41);
}

void quorum_completion_is_accounted() {
  Fixture f;
  const auto e = f.launch(Fixture::sum(4));
  f.rt.complete_rank(e, RankId(0));
  f.rt.complete_rank(e, RankId(1));
  CF_CHECK(f.rt.execution_state(e) == CollectiveState::SUCCEEDED);
  CF_CHECK(f.rt.accounting().snapshot().completed_bytes == 32);
  Accounting a;
  a.reserve(ReservationId(1), UINT64_MAX);
  CF_CHECK_THROWS(a.reserve(ReservationId(2), 2)); // would wrap to 1
  CF_CHECK(a.snapshot().reserved_bytes == UINT64_MAX);
}

void topology_states_what_it_knows() {
  Topology t{TopologyGeneration(1)};
  const auto n1 = t.add_node("a"), n2 = t.add_node("b");
  const auto x = t.add_device(n1, "x"), y = t.add_device(n2, "y");
  TopologyLink wrong;
  wrong.source_node = n1; wrong.dest_node = n1; wrong.source_device = x; wrong.dest_device = y;
  CF_CHECK_THROWS(t.add_link(wrong)); // y is on the other node
  TopologyLink l = wrong;
  l.dest_node = n2;
  t.add_link(l); // nothing known
  l.nominal.bandwidth_bytes_per_sec = 100;
  t.add_link(l);
  l.measured.bandwidth_bytes_per_sec = 40;
  t.add_link(l);
  const auto best = t.link_between(y, x);
  CF_CHECK(best && best->bandwidth_bytes_per_sec == 40u);
  const auto same = [] {
    Topology s{TopologyGeneration(3)};
    s.add_node("n");
    return s;
  };
  const auto first = same().digest();
  std::this_thread::sleep_for(std::chrono::milliseconds(2));
  CF_CHECK(first == same().digest()); // taken later, saying the same
}

void recovery_takes_no_authority_over() {
  PersistentState s;
  s.epoch = CoordinatorEpoch(4);
  s.live_boot = WorkerBootId(100);
  PersistedMeasurement m;
  m.id = MeasurementId(1);
  m.freshness = MeasurementFreshness::CURRENT;
  s.measurements.push_back(m);
  const auto r = Store::recovered(s);
  CF_CHECK(r.epoch == CoordinatorEpoch(5)); // a claim of the old epoch is stale
  CF_CHECK(r.live_boot.is_null());
  CF_CHECK(r.measurements[0].freshness == MeasurementFreshness::REVALIDATION_REQUIRED);
  s.format_version = 0;
  CF_CHECK_THROWS(Store::decode(Store::encode(s)));
}

void saves_do_not_share_a_temporary_file() {
  const std::string path = "contract_state.bin";
  std::filesystem::create_directories(path + ".tmp"); // the plain temporary name is taken
  PersistentState s;
  s.epoch = CoordinatorEpoch(3);
  CF_CHECK_NO_THROW(Store::save(path, s));
  CF_CHECK_NO_THROW(Store::load(path));
  std::atomic<int> failed{0};
  std::vector<std::thread> savers;
  for (int t = 0; t < 4; ++t)
    savers.emplace_back([&] { for (int i = 0; i < 10; ++i) { try { Store::save(path, s); } catch (const std::exception&) { ++failed; } } });
  for (auto& t : savers) t.join();
  CF_CHECK(failed.load() == 0);
  CF_CHECK_NO_THROW(Store::load(path));
  std::error_code ec;
  std::filesystem::remove_all(path + ".tmp", ec);
  std::filesystem::remove(path, ec);
}

struct Case { const char* name; void (*run)(); };
#define CASE(f) Case{#f, &f}
const Case kCases[] = {
  CASE(every_kind_runs_through_the_runtime),
  CASE(aborted_while_running_publishes_nothing),
  CASE(newer_group_ends_the_older_one),
  CASE(refused_plan_does_not_advance),
  CASE(planner_input_belongs_to_the_collective),
  CASE(planner_meets_every_requirement),
  CASE(groups_are_unambiguous),
  CASE(group_lifecycle_is_guarded),
  CASE(impossible_collectives_are_refused),
  CASE(measurements_are_never_overwritten_by_older_ones),
  CASE(quorum_completion_is_accounted),
  CASE(topology_states_what_it_knows),
  CASE(recovery_takes_no_authority_over),
  CASE(saves_do_not_share_a_temporary_file),
};

} // namespace

int main(int argc, char** argv) {
  const std::string only = argc == 3 && std::strcmp(argv[1], "--only") == 0 ? argv[2] : "";
  int run = 0;
  for (const auto& c : kCases) {
    if (!only.empty() && only != c.name) continue;
    ++run;
    std::printf("[test] %s\n", c.name);
    std::fflush(stdout);
    try { c.run(); } catch (const std::exception& e) { cftest::check_true(false, std::string(c.name) + " threw " + e.what()); }
  }
  cftest::check(run > 0, "at least one case ran");
  CF_FINISH("test_contract");
}
