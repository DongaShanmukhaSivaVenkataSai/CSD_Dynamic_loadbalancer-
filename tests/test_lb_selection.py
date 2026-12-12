from load_balancer import LoadBalancer


def make_lb(**kwargs):
    return LoadBalancer(["http://a", "http://b", "http://c"], **kwargs)


def by_url(lb):
    return {b.url: b for b in lb.backends}


def test_least_loaded_under_threshold_wins():
    lb = make_lb(threshold=10)
    b = by_url(lb)
    b["http://a"].active, b["http://b"].active, b["http://c"].active = 5, 2, 7
    assert lb.select().url == "http://b"
    assert lb.overflow_routed == 0


def test_latency_counts_towards_load():
    lb = make_lb(threshold=10)
    b = by_url(lb)
    b["http://a"].active, b["http://b"].active, b["http://c"].active = 1, 1, 1
    b["http://a"].ewma_latency_ms, b["http://b"].ewma_latency_ms, b["http://c"].ewma_latency_ms = 200, 10, 100
    assert lb.select().url == "http://b"


def test_backend_over_latency_threshold_is_avoided():
    lb = make_lb(threshold=10, latency_threshold_ms=100)
    b = by_url(lb)
    b["http://a"].active, b["http://a"].ewma_latency_ms = 0, 150   # idle but slow
    b["http://b"].active, b["http://b"].ewma_latency_ms = 6, 10
    b["http://c"].active, b["http://c"].ewma_latency_ms = 8, 10
    assert lb.select().url == "http://b"


def test_overflow_when_all_over_threshold():
    lb = make_lb(threshold=3)
    b = by_url(lb)
    b["http://a"].active, b["http://b"].active, b["http://c"].active = 5, 4, 9
    assert lb.select().url == "http://b"
    assert lb.overflow_routed == 1


def test_dead_and_excluded_backends_are_skipped():
    lb = make_lb()
    b = by_url(lb)
    b["http://a"].alive = False
    assert lb.select(exclude={b["http://b"]}).url == "http://c"
    b["http://c"].alive = False
    assert lb.select(exclude={b["http://b"]}) is None


def test_failures_mark_down_and_success_recovers():
    lb = make_lb(fail_threshold=3)
    a = by_url(lb)["http://a"]
    for _ in range(2):
        lb.record_failure(a, "test")
    assert a.alive
    lb.record_failure(a, "test")
    assert not a.alive
    lb.record_success(a)
    assert a.alive and a.consecutive_failures == 0


def test_near_ties_are_spread():
    lb = make_lb()
    b = by_url(lb)
    b["http://a"].ewma_latency_ms, b["http://b"].ewma_latency_ms, b["http://c"].ewma_latency_ms = 10, 15, 20
    picks = {lb.select().url for _ in range(200)}
    assert picks == {"http://a", "http://b", "http://c"}


def test_open_websockets_weigh_less_than_inflight_requests():
    lb = make_lb(threshold=100)
    b = by_url(lb)
    b["http://a"].active, b["http://a"].open_websockets = 4, 4  # 4 idle sockets  -> 0.8
    b["http://b"].active = 2                                    # 2 live requests -> 2.0
    b["http://c"].active = 3
    assert lb.select().url == "http://a"


def test_ewma():
    lb = make_lb(ewma_alpha=0.5)
    a = by_url(lb)["http://a"]
    a.record_latency(100, 0.5)
    a.record_latency(200, 0.5)
    assert a.ewma_latency_ms == 150
