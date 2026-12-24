package com.flower.ephemra;

import java.util.ArrayList;
import java.util.List;

/** Records every event, in order, for tests. */
final class RecordingEphemraObserver implements EphemraObserver {
  private final List<Object> events = new ArrayList<>();

  @Override
  public synchronized void onEstablishAttempt(EstablishAttempt event) {
    events.add(event);
  }

  @Override
  public synchronized void onEstablished(String nodeId) {
    events.add("established " + nodeId);
  }

  @Override
  public synchronized void onLost(Lost event) {
    events.add(event);
  }

  @Override
  public synchronized void onHeartbeat(Heartbeat event) {
    events.add(event);
  }

  @Override
  public synchronized void onAbandonedHeartbeatCompleted(AbandonedHeartbeatCompleted event) {
    events.add(event);
  }

  @Override
  public synchronized void onHeartbeatWithheld(HeartbeatWithheld event) {
    events.add(event);
  }

  @Override
  public synchronized void onSweepTick(SweepTick event) {
    events.add(event);
  }

  @Override
  public synchronized void onMembershipChange(MembershipChange event) {
    events.add(event);
  }

  @Override
  public synchronized void onAnomaly(Anomaly anomaly) {
    events.add(anomaly);
  }

  synchronized List<Object> events() {
    return List.copyOf(events);
  }

  /** The events of one kind, in order. */
  <T> List<T> of(Class<T> type) {
    return events().stream().filter(type::isInstance).map(type::cast).toList();
  }

  synchronized void clear() {
    events.clear();
  }
}
