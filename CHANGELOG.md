# Changelog

## Unreleased

### Before you upgrade

- Upgrade the Master and the Agents in any order. No table changes.
- **Jobs that leave a process behind on purpose** (a service started with `nohup`): the run
  now ends when that process does. Start such a service outside the job's process group
  (`setsid`), or give the job a `timeout_seconds`.
- **Azure Functions that answer `202 Accepted`:** their runs were `SUCCESS` and are `FAILED`
  now. Have the function answer when its work is done.

### Security

Nothing in this version cures a weakness.

### Fixed: runs that were reported otherwise than they ended, or never ended

- **The run of a job that printed a NUL to its error output never ended.** PostgreSQL does
  not store one. The Master gave the outcome up after five attempts, and the run stayed
  `RUNNING` and kept its job's slot. A NUL is written as `\x00` now, by the Agent, and by
  the Master for Agents that are not upgraded yet. For a run that is open because of it,
  upgrade the Master and replay its dead letter.
- **A full disk under the log directory made jobs fail.** The Agent stopped reading the
  job's output, so the job's next line failed, and what it said of its rows was lost. It
  now reads on without the log file, and warns.
- **A job whose first process had started a loader in the background and ended was a
  success while the loader ran,** if that wrote its output elsewhere
  (`loader > its.log 2>&1 &`). The run is over when all of the job's processes are. The
  time limit and a cancellation end them all, as before.
- **A retry on a host whose clock is behind was passed over** when it ended, by that clock,
  before the attempt it retried: a run whose retry succeeded stayed `FAILED`, and what
  depends on it did not start.
- An outcome that is too large for one message of Kafka always arrives. The last, short
  form still had parts without a limit of their own: what a job's run state held beside the
  fields that are used, a very long address of the evidence, and a very large number of
  empty signals.
- An Agent knows a job that an earlier process of it left running by when its first process
  started. That is taken as the job starts; it was taken later when the database did not
  answer, and could be missing. On macOS it does not depend on the language and time zone
  of the Agent any more. Where it is missing, the job is waited for: it was taken for gone,
  and could be started beside itself.

### Fixed: managed jobs that were started twice, or judged too early

- **Lambda, Azure Functions, Synapse and Cloud Functions are asked once.** After an error
  500, or no answer, the Agent sent the same job to the first three up to four times, and
  stopped at an error of the fourth. These services run a job again each time, and it may
  have loaded its rows before the error. The AWS library
  repeated by itself, too: a Lambda function that took more than a minute was invoked again
  while it ran. Such a run is `FAILED` now and says that its end is not known. A governed
  one waits for a person. A request that the service turned away because there were too many
  is sent again.
- Glue and EMR: before a job is submitted again after an error, the Agent looks whether the
  first submission was taken. On an EMR cluster it looked at the last 50 steps only.
- A job that the service refuses to start, because it does not exist there or the Agent may
  not start it, ends its run as `FAILED`. It stopped the Agent, five times over, and its run
  stayed open.
- EMR: a run is over when all its steps are. It was `FAILED` at the first step that failed,
  while the cluster went on with the next.
- Dataproc: a job that Dataproc starts again by itself (`ATTEMPT_FAILURE`), or that is being
  cancelled, is not over.
- Azure Functions: `202 Accepted` is no success: the work was taken on, and how it ends is
  not known.

### Changed

- A run that failed after its vault token or its cloud credentials had expired says so in its
  error.
- The security scan is the current one (`71edf3c9`): it also looks up everything that a
  Maven module depends on.

### Documentation

- What is said of Agents before v1.7.0 was too little. They start a local job again also
  when the database is restarted under them, and can say that rows may be sent again when
  they may not (docs/governance-handoff.md; the upgrade steps of v1.7.0 below).
- docs/architecture.md is brought up to date. It names five open points.
- Each version here has its date.

### Known

- A vault token is not renewed while a job runs. It lasts an hour at most, counted from the
  dispatch, also while a job waits for its file: reveal within the hour, or split the work.
- A Lambda function has 90 seconds.
- A Glue job with `MaxRetries` is started again by Glue itself, which Orchestra does not see:
  set it to 0.
- A dispatch that fails five times because of the Agent's host, such as a full disk, goes to
  the dead letters, and its run stays open until it is replayed.
- Jobs of different runs are compared by the clocks of their hosts: keep those in step.

## v1.8.1 — 2027-01-02

Nothing to do at the upgrade: no table changes, and the one new setting is optional.

### Changed: the console opens your project

It opened a project called `finance`, whatever a deployment's own was called. It opens
the one in its address now (`?project=<id>`), or else the one that
`master.api.console.project` names in the Helm chart (`ARTIO_ORCHESTRA_CONSOLE_PROJECT`
without it). With neither it asks. The address follows the project you apply, so a reload
or a link opens the same one. It names a project and gives no access to it.

## v1.8.0 — 2026-12-28

**A file releases one run, and an Agent waits for its database.** What an operator does:

1. Empty the watched directories of what has been loaded.
2. Upgrade the Master. It adds two columns to `child_heartbeats` and three tables to the
   Agents' journal; Master processes of an earlier version then refuse to start.
3. If the Agents have database roles of their own, run
   `deploy/postgres/bus-agent-grants.sql` again.
4. Replace all replicas of each Agent together.

### Fixed: a file that stays in its directory was loaded again after a restart

**Who is affected:** jobs that wait for a file (`arrival`) and leave it where it is.
Watches of a control file, and `artio-run` with `archive_to`, move theirs away after
a success.

Which files a watch had run for was only in the Agent's memory. After any restart, and in
each replica, a file that was still there released another run. It is in the journal now,
written before the run is released. One arrival (path, size and modification time)
releases one run and its retry.

- **Before the upgrade, empty the watched directories of what has been loaded.** Nobody
  knows whether a file that is there when the new version first looks was loaded. For a
  governed job that is not declared repeatable, the first dispatch that finds such files
  ends as `FAILED`, once, names them and runs nothing: `touch` those that are to be loaded.
  Other jobs run on them, as after every restart before.
- **A failed run has used its file.** A restart no longer releases it again. Its retry runs
  on it; to have it loaded otherwise, `touch` it. A file that is moved out and in again, or
  copied, can have kept its time, and then releases nothing. If it was written again before
  the retry began, the retry loads it as it is now, unless another run has. A control file
  whose `.used` you take off its name again has to be touched too.
- A retry finds the files of the failed attempt in the journal. In another process it had
  to take what was there.
- **Upgrade the Master first, and then run `deploy/postgres/bus-agent-grants.sql` again** if
  the Agents have roles of their own: there are three new tables. An Agent that started
  before that logs a warning and goes on from memory: restart it then. The file is all or
  nothing now; run too early, it left some grants out. Replace all replicas of an Agent
  together.
- Known: a directory that gets another name, or a watch with another `watch_path`, makes
  all files there new arrivals. A file that has not been seen for 400 days is forgotten.
- Watches for `modify` and `delete` are as they were.
- A watch with any `marker` other than `false`, `0` or `no` is one of control files: a run
  gets one, and that one is renamed. With a value such as `ctl` a run got all that were
  there, and all were renamed.

### Changed: an Agent waits for a database or a broker that does not answer

- One failed statement was enough: the Agent took no new work until its local jobs had
  ended, hours perhaps, and was then started again. It now waits, and goes on where it was
  when the answer comes. Its local jobs run on, with their time limits, and what ended
  meanwhile is reported afterwards.
- An outage no longer counts as a failed attempt at a dispatch, and no longer sends one to
  the dead letters.
- A paused Agent is `PAUSED` in the health projection and the console, with since when and
  why, when its heartbeat can still be sent. Upgrade the Master first: `child_heartbeats`
  gets two columns.
- A password that is refused, or a database that is not there, is no outage: the Agent
  ends, as before. So does one with nothing in hand after ten minutes. A password or DSN
  in a file is read again for each new connection.
- An Agent that is about to stop and waits for its local jobs is shown as `PAUSED` too,
  with the reason. It looked healthy, and took no work.
- A run whose identity cannot be had because the token service does not answer waits, for
  up to an hour, while the others go on. It stopped the Agent. So did an identity that the
  service refused; that fails the run.
- A server that takes the connection and then does not answer is given up after 60
  seconds.
- Every connection of the Agent to PostgreSQL has a limit on how long it can hang
  (`connect_timeout`, keepalives, `tcp_user_timeout`); what the DSN says itself stands. On
  Kafka the Agent tries a message for 20 seconds at a time instead of 300.

### Fixed

- An Agent that stops tries to store a result until 30 seconds after its stop limit. It
  gave up 30 seconds after its last job had ended.
- A file watch whose time limit passed while nobody looked was `SKIPPED` though its file
  was there. The file is looked at first.
- The handle of a managed job that could not be stored right after the job was submitted
  was lost, and the job could be submitted again.
- **On Kafka, a run whose outcome was too large for one message never ended.** The Agent tried it
  again and again, was started again five times, and each process took no new work for up to ten
  minutes. How a run ended always arrives now:
  - Text goes out as it is. Each letter outside ASCII was sent as an escape of six bytes, so an
    evidence bundle within its limit of 512 KiB could become larger than what Kafka takes.
  - All outputs of a job together are cut to 32 KiB, and its error to as much, when the message is
    too large with them. It was 32,768 letters for each.
  - What is too large even so goes out as a last, short form: the status, whether the rows may be
    sent again, `repeatable`, the parameters and up to 32 KiB of signals, and in `evidence_error`
    that the bundle was too large, and its size. The pointer to a managed job's evidence stays.
  - A parameter (`param.<name>`) is never cut, as a job that depends on the run takes it. Where the
    parameters do not fit even alone, or the signals have more than 32 KiB, they are left out
    and `error` names the first of them.
  - A run that succeeded, and whose bundle, parameters or signals were left out, is
    `COMMITTED_PENDING`: its alerts are sent, it is not run again, and what depends on it does not start.
    `guidance` and the alert say what was not sent, and to start the jobs that wait for it with Run now.
    Where its evidence is still to come and is delivered later, the run succeeds, and jobs that
    depend on it start without what was not sent.
- The alert and the console ask for an evidence bundle only when the evidence is what is pending.
- **A control file with half a character in it, such as `"caf\ud83d"`, held its run up for ever.** Neither
  the Agent's journal nor a message takes such a text, and every attempt to report the run failed. It is
  written out as `\ud83d` in the outcome now.
- The limit of 512 KiB for a bundle counts its size as it is sent, in the Agent and in
  `POST .../runs/{run_id}/evidence`. The API counted escapes, and refused bundles that the Agent takes;
  the Agent counted the file, and white space in it.
- A bundle delivered later that was too large together with its run's output was tried every
  15 seconds without end. It goes out with the output cut.

## v1.7.1 — 2026-12-27

### Fixed: files that were never loaded, without a word

**Who is affected:** jobs that wait for a file (`arrival`), in every version before this
one. Upgrade the Agents; the Master is unchanged, and the order does not matter.

- **Several control files that were there together** (a watch with `marker`), as after a
  weekend or an outage: one run had the parameters of one of them, and after its success
  all of them were renamed `.used`. The others were never loaded. Now each dispatch takes
  one, the oldest first, and the others stay for the next dispatches.
- **A file that came after a run had failed and before its retry began:** the retry took it
  for used, and it released no run until the Agent was restarted. Now it releases the next
  dispatch.

**What to do**

- Look in the watched directories for control files named `.used` whose data was not
  loaded: compare their business dates with the runs. To have one loaded, upgrade the Agent
  and then take the `.used` off its name again.
- Until the Agents are upgraded, put one control file at a time, and the next once the one
  before is renamed.
- **One control file is taken for each time the schedule comes round.** After several days
  without runs, a job that runs once a day stays as many days behind. Let its schedule come
  round more often until it has caught up. The Agent logs a warning when more than one
  control file waits.
- A control file that is refused still holds up those after it: each dispatch ends
  `SKIPPED` and names it. Correct it, or move it away.

## v1.7.0 — 2026-12-27

**A governed run that may have loaded rows is not run again by itself any more. A
person decides.** Until now several kinds of failure, and every stop of an Agent
under a local job, ran it again without a word, and a job that appends rows could
load them twice.

**Who is affected, and what to do:**

- **Governed jobs that can be repeated** (they replace a partition, merge on a key,
  or read only): declare it, `"repeatable": true` in `artio_orchestra_governance`, or
  their failed runs wait for a person. Not declared means not repeatable.
- **Governed jobs that do not run `artio-run`,** reverse runs, and managed jobs
  (Databricks, EMR, Glue and so on) that failed after they were submitted: Orchestra
  has no proof that such a run left no rows, so it is no longer retried unless the job
  is declared repeatable. Nor is a run that `artio-run` refused before it began.
- **Jobs without governance that run `artio-run`** and whose run directory the Agent
  cannot read, for instance because the job runs inside a container: their failed runs
  wait for a person now. Let the Agent read the directory.
- **Other jobs without governance** are retried as before: set `restart` or `RERUN`
  only for those that can be repeated.
- **Whatever stops an Agent** has to give it more time: an Agent told to stop now lets
  its local jobs end, for up to 600 seconds. The chart does it. Under Docker or
  systemd see docs/governance-handoff.md ("When an Agent ends under a local job").
- **With one Agent,** nothing new starts while it waits for its local jobs to end. That
  is up to 10 minutes at a restart. After an error of its own, such as a lost database
  connection, it is as long as those jobs take. The log says "the Agent stops".
- **With several replicas,** another one takes over about 90 seconds after one was
  killed. A governed job that was running is not started again: its run waits for a
  person.
- **Alerts:** somebody has to read them. Configure `escalation_channels` or `NOTIFY`
  for governed jobs. The same document says what to do ("A run that waits for a
  person").

**Upgrade the Master first, then every replica of every Agent.** A Master of this
version takes a failed governed run of an earlier Agent that does not say whether its rows
may be sent again as one that must not be; where such an Agent says that they may, it is
believed, and it could be wrong (docs/governance-handoff.md). The Master also adds columns
to the Agents' journal that an Agent's role may not be allowed to add. Between the two steps a
governed run that fails, and whose Agent does not say whether its rows may be sent
again, is alerted on instead of retried. Begin when no local job runs, before you touch
the Master or its database: an earlier Agent leaves its jobs to be run a second time when
it stops, and also when the database is restarted under it. Replace all replicas of an
Agent together: an earlier one does not say what it has in hand.

**File watches without a control file:** move files that have been loaded out of the
watched directory before you upgrade. An Agent that starts does not know which files an
earlier process, or another replica, has already run for, and runs the job again for one
that is still there.

### Fixed: a local job was run again when its Agent stopped

**Who is affected:** every local job, in every version before this one. An ordinary
restart or upgrade was enough.

- An Agent that was told to stop waited for its running jobs and then ended without
  reporting them; the next one ran them again. It now takes no new work, reports each
  job as it ends, and at the limit (`ARTIO_ORCHESTRA_STOP_LIMIT_SECONDS`, 600; chart
  `agent.stopLimitSeconds`), or at a second signal, ends those that are left with all
  their processes and reports that. An Agent that stops because of an error of its own
  does the same, without a limit.
- When an Agent process ends without a word, a governed run is not started again. It
  ends once, as `FAILED`, with what is known of the job's process. A job that still runs
  is waited for. A job that had only waited its turn is run.
- With several replicas, the PostgreSQL transport gave a dispatch to a second one after
  five minutes, and that one ran the job beside the first. The journal now says whose a
  job is. It is asked in the same statement that marks the job as started, so only one
  replica starts it.
- A job that starts its loader in the background and ends is over when the loader is, as
  before. The Agent stood still meanwhile; it now goes on with its other work, and the
  job's `timeout_seconds` and a cancellation end the loader too.
- A file watch whose job could not be started at once, because no local resource was
  free, was never released again by the same file.

### Fixed: rows could be loaded twice when a governed run was retried

The Master retries a failed run unless its Agent says that its rows must not be sent
again (`run_state.rows_must_not_be_resent`). The Agent said that they may in cases it
could not know, or said nothing. It now says so only with proof that nothing was
committed. These are cured by it:

- An earlier attempt at the run was started and nobody knows how it ended: another
  Agent process had it, or the machine under it was taken away. The last attempt
  answered for itself only.
- The job left its evidence bundle and then failed or was killed.
- A managed job was submitted and failed.
- The Agent stopped the job because of an error of its own.
- The job named no `artio-run` run that the Agent recognised: it was a job of another
  kind, a reverse run, its lines had a prefix, or the line was in the part of a long
  output that is cut out. Reverse runs and prefixes are recognised now.
- The job started several runs, and one before the last had committed.

**The Master** takes a governed failure whose Agent does not say as one that must not
be sent again, and so it does when the run's own bundle says it. The console says it on
the run, and the alert says how to start it again on purpose.

### Added: `repeatable`, for governed jobs that do no harm twice

`artio_orchestra_governance.repeatable` in a job's extra attributes. The API refuses
anything but `true` and `false`. The console shows it on the job and on its failed
runs, and the operator audit log has who declared it or took it back.

### Fixed: a cancelled run could end twice, and its job go on

With several replicas, the one that was given a cancellation reported the run as
cancelled while the job ran on in another, which then reported it as failed; that could
be retried. The replica that has the job now ends it, and the run is `CANCELLED` when
the job is gone. A run that is over is never reported a second time. A job that had ended
just before it was cancelled is reported as it ended, and the error of any other
cancelled run whose job had been started says that it may have committed rows.

### Fixed: a job ran again when its outcome could not be published

**Who is affected:** every job, governed or not, on either transport.

The Agent published a finished run's outcome first and wrote its journal
afterwards. When publishing failed, or the Agent stopped in between, the job ran
again from the start. The outcome, with its evidence, is now in the journal before
it is published. The next to have the dispatch, the same process or another,
publishes it from there and does not run the job.

- `agent_executions` gets three columns: `final_outcome`, `local_job` and
  `cancellation`. The Master (PostgreSQL transport) or the Agent adds them on its first
  start. An Agent whose role may not add them logs a warning. Until the Master has been
  upgraded, such an Agent can run a job again whose outcome it could not publish, and
  ends a governed job that had only waited its turn as failed.
- When a dispatch ends in the dead letters because its outcome could not be
  published at any attempt, replay it: `artio-orchestra dead-letter replay`
  publishes the outcome, and nothing runs.
- To go back to v1.6.7, stop the Agents and then look for what they left:
  `SELECT message_id, final_outcome IS NOT NULL AS ended, local_job FROM
  agent_executions WHERE status = 'ACTIVE'`. An earlier Agent runs every local job in
  that list again: one that has ended and only was not reported (`ended`), and one that
  may have been started (`local_job` is not `HELD`). Start this version once more to have
  them reported, or see to them by hand. The columns can stay.
- A run's control file is marked used before its outcome is published. If an Agent
  stopped between the two, the file could release the same window again.

### Fixed: on Kafka, a job with a very long output ran again and its run never ended

- Kafka takes messages up to 1 MB unless it is told otherwise, and a job's output
  and error can be 1 MiB each. An outcome that Kafka refuses as too large is now
  published with the last 32,768 characters of each, and if that is not enough without
  its metrics and the rest of its lists of artifacts and datasets. The job's log file
  has the whole output.

### Fixed: a file watch that expired hid a run that had been started

- When a dispatch was taken again and the file that had released it was gone, the
  run ended `SKIPPED`, which says that nothing was attempted. It now ends `FAILED` and
  says that an earlier Agent process had started it.

### Fixed: one failed question about a managed job cancelled it

- A single error while the Agent asked for a remote job's status or result, such as
  a network error, cancelled the job and stopped the Agent. The Agent now asks again
  every 15 seconds and logs a warning each time.
- The run ends as `FAILED` when its service has said for five minutes that it does not
  know the execution or may not be asked, or has not answered for four hours. **The job
  may then still be running at the service**; the error says so. One without governance
  is retried if it has a retry.
- A cancellation by a person ends such a run at once, whatever the service answers. When
  the service did not cancel the job, the run's error says so.

- When an Agent ended while it submitted a job to Lambda, Cloud Functions, Azure
  Functions or Synapse, the next one submitted it again. A governed run now ends as
  `FAILED` for a person to look at.

### Known

- Which files a watch has already run for is kept in the memory of each Agent process, as
  in every version before. With several replicas, or after a restart, a file that is still
  in the directory can release another run. Use a control file, which is renamed after its
  run succeeded, or have the job move its files away.
- A replica that stands still for longer than its lease of 60 seconds is taken for gone.
  A repeatable job, or one without governance, is then started by another replica, and
  for about a second after the first goes on both can run.
- A job left behind by an Agent that was killed is waited for on the same host. One
  without `timeout_seconds` that hangs is waited for until somebody cancels its run.
- A job's processes are those of its process group. One that a job moves out of the
  group (`setsid`) is not seen, and is not ended with it.

## v1.6.7 — 2026-12-24

### Fixed: a failed run was retried without end

**Who is affected:** every job with `recovery_policy.restart`, or a `RERUN`
action, on either transport and in every version before this one. The documented
behaviour is one retry. A job that kept failing was run again and again, as fast
as it failed, until it succeeded or somebody stopped it, and each attempt sent
the alerts and queued the compensating job again.

The Master recognised a retry by an id that Agents do not send, so it took each
retry's failure for a first one. It now recognises it by the id Agents do send,
and also by the attempt number that every outcome carries, so either is enough.
Loops under way end when the Master is upgraded: no Agent has to be.

- A job with both a `RERUN` action and `restart` was retried twice at once. It is
  retried once.
- The recovery policy sends at most two alerts per channel for a run: that it
  failed and is retried, and that it has failed for good. It queues the
  compensating job once, after the retry has failed too; it used to queue it
  beside the retry.
- A retry carries what the failed attempt was dispatched with, such as its
  business date; it carried nothing. It holds the job's concurrency slot, can be
  cancelled, and is sent once however often the outcome is delivered.
- A job that waits for a file can be retried: the retry runs on the file that
  released the failed attempt. This needs an Agent of this version. "Run now" on
  such a job is refused with the reason; it was accepted and then failed.

### Removed: `retries` on a job

It was stored and did nothing. The API refuses a value other than 0 and names
`recovery_policy.restart`, which retries a failed run once. It is gone from the
console, the API's answers and the documents. The AutoSys, Control-M and Tidal
importers turn a rerun count above 0 into `restart`, and each imported job has
`warnings` that say it is once.

### Fixed: the PostgreSQL transport could lose a message

**Who is affected:** installations that run on the PostgreSQL transport
(`ARTIO_ORCHESTRA_TRANSPORT=postgres`, chart `transport: postgres`), in every
version before this one. Kafka, the default, is not affected by this. An Agent on
Kafka could lose a dispatch in another way; see "on Kafka, an Agent that
stopped" below.

**Upgrade the Master first, then the Agents.** The Master installs a trigger
that covers every publisher, earlier versions included. A consumer is fixed
once its own process is upgraded: until then an Agent of an earlier version can
still pass over a message in the second and third way below. Then look for
messages already lost: docs/retention.md ("Finding a message an earlier version
passed over") has read-only queries, and how to deliver one now. They stay
findable, because no message is purged until one retention period after the
upgrade.

A consumer group could commit past a message it had never received, and the
message was never delivered: a job that did not run, or a run whose outcome
the Master never saw. Three ways, all reproduced on PostgreSQL 17:

- Two processes published to one topic at the same moment, and the one with
  the lower offset committed last.
- Two replicas polled at the same moment. One skipped the row the other was
  claiming, and committed past it; if the other then stopped, the message was
  lost.
- Two consumer groups polled one topic at the same moment, as two Agents of
  one project do. One skipped the row the other had locked, and never got it.

Now a trigger on `artio_orchestra_bus_messages` numbers a topic's messages in
the order they commit, and a group commits only up to its first message that is
not acknowledged. Replicas of a group claim one at a time. Before, two replicas
of an Agent could also receive one dispatch at once, and both ran the job.

### Fixed: a quiet topic held a busy process back

- The outcome consumer polls for heartbeats after every outcome, and waited
  for one: 1 second on Kafka, 0.2 on the PostgreSQL transport. That held it to
  about one outcome a second on Kafka and five on PostgreSQL. The Agent waited
  the same way for cancellations before each dispatch. Both now wait only after
  a round in which no topic had anything, and on Kafka on all of the loop's
  topics at once. An idle process asks as seldom as before.

### Fixed: on Kafka, an Agent that stopped could lose a dispatch it held

- An Agent holds several dispatches at once: remote runs under way, runs
  waiting for their turn, dispatches waiting for a file. When a later one
  finished first, its Kafka commit covered the earlier ones too. If the Agent
  then stopped, they were not delivered again: a waiting job never ran, and a
  remote run's outcome was never reported. A partition is now committed only up
  to the first dispatch still held. After a restart, later ones that had finished
  are delivered again, and the execution journal recognises them.
- A dispatch for which no local resource was free was dropped until the Agent
  restarted. It is now held and tried again.

### Fixed: a job that cannot be started stopped the Agent and left its run running

- A missing or unexecutable command, no command at all, a malformed governance
  block, a runtime this Agent has no driver for, a wrong `target_ref` or a file
  watch with a wrong setting stopped the Agent. After five restarts the
  dispatch went to the dead letters and its run stayed `RUNNING`, while the
  Agent's other jobs were interrupted each time. The run now ends `FAILED` with
  the reason, is retried as configured, and the Agent goes on.
- A fault of the Agent's own, such as its database, the broker or the host being
  out of processes, is not a failed run: the dispatch is delivered again, as
  before.

### Fixed: on Kafka, a process started before its topics stopped

- The Master's consumers and the Agent ended with "Subscribed topic not
  available" and had to be restarted until the topics existed. They now wait
  for them. An Agent whose heartbeat topic does not exist logs a warning and
  tries again at the next heartbeat.

### Fixed: Agents of one project no longer dead-letter each other's dispatches

- Every Agent of a project reads the project's topic, and treated a dispatch
  for another Agent as an error. It now acknowledges and skips it. A malformed
  dispatch still goes to the dead letters, as does one for another tenant, one
  with no Agent resolved and, on the PostgreSQL transport, one for an Agent
  that has never polled the topic.
- docs/retention.md ("Clearing dead letters that were never errors") says how to
  tell the old ones apart and remove them.

### Fixed: a governed run whose evidence is missing or refused now ends

The refusal stands: nothing is signed or imported, and the run is not a
success. But it used to stay `RUNNING`, which blocks its job, and an Agent
whose job left no bundle stopped, and ran the job again when it restarted.
docs/governance-handoff.md ("Evidence that is missing or refused") has the
rules.

- **The Agent** ends a run that left no bundle it can sign. A job that exited
  0, or whose `run-state.json` says it committed, is `COMMITTED_PENDING`, and
  its evidence can still be delivered. Any other has `FAILED`. One that was
  killed or timed out may have committed, so the Master alerts on it and
  neither retries nor compensates it, whatever the job configures. This
  includes a governed job stopped by its own timeout, which was retried.
- **The Master** ends a run whose evidence it refuses: a success becomes
  `COMMITTED_PENDING`, a failure stays `FAILED`. The run's `evidence` is
  `REJECTED`, and `run_state.evidence_error`, the console and the alert say
  why. The same holds when every attempt to fetch or store the evidence failed.
- **`artio-orchestra dead-letter`** works on the PostgreSQL transport. Fix the
  cause (register the dataset, add the key) and replay the outcome: the run
  becomes what the Agent reported. `--dead-letter-id` replays one and leaves the
  rest. A run left `RUNNING` by an earlier version ends the same way.
- Upgrade the Master before the Agents: an earlier Master would retry a failed
  run that may have committed.

### Added: evidence keys in the Master chart

- `master.governance.verificationKeys` and `sourceKeys`. Until now a
  Deployment had to be patched for the Master to verify any evidence.
  `--set-file master.governance.verificationKeys.<agent id>=agent.pem` works
  with `--reuse-values`.

### Docs

- The quickstart said a job can run without a schedule. It cannot: the schedule
  holds its routing.

### Fixed: the retention purge keeps up with a busy installation

Each purge removed at most 1,000 rows an hour from a table, so a site writing
more than 24,000 a day never caught up (#57). v1.6.6 fixed this for the
operator audit log; the same now holds for finished runs, consumed events,
released reservations, sent dispatches, sent notifications and the Agent's
execution journal.

- A run takes 1,000-row batches from each table in turn, each batch its own
  transaction, for about a second in all, and returns after ten seconds for
  the tables that still have overdue rows. The audit log now shares that
  second with the other tables the outcome consumer purges.
- Processes that purge the same table at once take different rows. The second
  used to wait for the first and then find nothing.
- The Agent's journal purge read the whole table. It now uses an index,
  `idx_agent_executions_completed_at`, which the Master (PostgreSQL transport)
  or the Agent creates on its first start; the other tables already had one.
  Writes to `agent_executions` wait while it is built. An Agent whose role may
  not create it logs a warning and runs without it until the Master is upgraded.
- Processes that start together no longer fail when they create the same bus or
  journal table or index at the same moment.
- The Master chart sets the batch size and interval:
  `master.retention.batchSize` (default 1000) and
  `master.retention.purgeIntervalSeconds` (default 3600).
  `helm upgrade --reuse-values` from an earlier chart uses these defaults.

### Fixed: the dispatch ledger, run requests and retry history were never purged

- `scheduler_dispatches` and `scheduler_skipped_slots`: old slots go, except
  one that an evaluation can still come back to, so a purge never makes a job
  run again.
- `run_requests`: requests dispatched, rejected or cancelled long ago go.
- `consumer_retries`: the Master removes the retry history of acknowledged
  records, as the Agent does.
- docs/retention.md ("Live Projections") lists every table that is never
  purged, why, and how much the growing ones take.
- The `dispatch-ledger`, `run-requests` and `consumer-retries` schemas get an
  index each, or two, on first start. Processes that start together no longer
  fail when they upgrade one schema at the same moment.

### Fixed: four tables that were never purged

docs/retention.md ("When a row may go") gives the rule for each and why it is
safe.

- `scheduler_run_attempts`: a run's attempts now go with it. Attempts left
  behind by earlier versions are removed once older than the retention period.
  `scheduler-state` schema version 7 adds the index for this, so v1.6.6
  processes refuse to start against an upgraded database.
- `artio_orchestra_bus_messages` (PostgreSQL transport): the outcome consumer
  removes old messages that every consumer group has committed. Unread and
  claimed messages stay, and so do dead letters.
- `agent_managed_results`: the Agent removes old results that no execution
  still under way needs.
- `agent_consumer_retries`: the Agent removes the retry history of
  acknowledged records. A poison message's row is now marked `COMPLETED` once
  the message is in the dead letters; until then it stays, so its attempts are
  not started again. `EXHAUSTED` rows from earlier versions stay.
- The Agent chart has `agent.retention.days` (30), `batchSize` (1000) and
  `purgeIntervalSeconds` (3600), and `helm upgrade --reuse-values` works. If
  you set `ARTIO_ORCHESTRA_RETENTION_DAYS` through `agent.extraEnvFrom`, move
  it to `agent.retention.days`: the chart's value now wins.

### Fixed: a run waiting for evidence, and a result not yet reported, are kept

- A `COMMITTED_PENDING` run was purged like a finished one once past
  `ARTIO_ORCHESTRA_RETENTION_DAYS`. Its evidence could then no longer be
  delivered, and the jobs that depend on it waited for good. It now stays
  until its evidence is delivered.
- An Agent deleted a Lambda or Azure Functions result when it read it from its
  journal database, before reporting the outcome. If it stopped in between,
  or an error interrupted the run, the result was lost and the run failed.
  The result now stays until the execution completes, and the purge removes it.
- The Google Cloud Functions client can keep its results in the journal
  database too. It kept them only in memory, so a restart lost them.

## v1.6.6 — 2026-12-23

### Security: an accepted bundle's signature is kept, exported and verifiable offline

The Master verified the Agent's Ed25519 signature on a governance bundle and
then dropped it, so nobody could check it again later.

- `governance_signed_bundles` (schema component `governance-evidence`, version
  3) keeps, for each bundle accepted, the exact canonical bytes that were
  signed, the signature, the algorithm, the key id, and a copy of the public
  key it verified with and its SHA-256 fingerprint. A later key rotation does
  not affect it. It is append-only like the other governance records.
- `artio-orchestra signed-bundle export --project-id P --run-id R --output F`
  writes one run's signed bundle to a self-contained JSON file
  (`artio-orchestra-signed-bundle-v1`), and `artio-orchestra signed-bundle
  verify F --public-key KEY.pem` (or `--key-fingerprint sha256:...`) checks it
  with no database or network. The key in the file is never enough: `verify`
  refuses to run without one supplied separately.
- `evidence-archive export` archives the records as a new kind,
  `signed_bundle`, and `verify` checks each archived signature. Existing
  segments are unchanged and still verify. A segment also ends once its
  records reach 32 MiB, so large bundles do not grow an export's memory.
- Runs in the API carry `evidence.signature`, `RECORDED` or `NOT_RECORDED`.
  Evidence accepted before this version, or registered through the API, has
  no signature on record and is reported as "signature not recorded".

### Security: the operator audit log is tamper-evident

`operator_audit_records` could be edited or deleted without a trace, and the
retention purge left none either.

- Each project's records form a SHA-256 hash chain (schema component `audit`,
  version 2). A database trigger numbers and links each record under a lock on
  the project's chain, so concurrent Master replicas extend one chain. Another
  trigger refuses to update a record, or to delete one outside the purge.
- The purge leaves a checkpoint in `operator_audit_checkpoints` (chained, and
  never purged), so what it removed is distinguishable from a deletion. If
  what it removes does not verify, the checkpoint says so, and every later
  verification fails.
- The log has its own retention setting,
  `ARTIO_ORCHESTRA_AUDIT_RETENTION_DAYS` (chart `master.retention.auditDays`),
  default 365 days: PCI DSS v4.0.1 requirement 10.5.1 asks for at least 12
  months. `ARTIO_ORCHESTRA_RETENTION_DAYS` (now also in the chart, as
  `master.retention.days`) still covers run history and the rest, default 30.
- The audit purge removed at most 1,000 records an hour, so a site writing
  more than 24,000 a day never caught up. It now works in batches of 1,000
  for up to a second and returns after ten seconds while any are overdue. It
  finds them with an index probe per project, not a scan of the table.
- `evidence-archive export` anchors each chain's head in the write-once
  archive, using the project anchor blocks that were already there.
- `artio-orchestra audit-log verify [--archive-uri U]` replays the chains and
  compares them with the anchors; the chart runs it beside the evidence
  archive's `verify` as a third CronJob.
- `GET /projects/{project_id}/audit` returns each record's `sequence`,
  `previous_sha256` and `record_sha256`.
- docs/retention.md says what this does not detect: without the archive,
  someone with full access to the database can rewrite the whole chain.

### Upgrading

**Operator audit records are kept longer after this upgrade:** 365 days
instead of the 30 that `ARTIO_ORCHESTRA_RETENTION_DAYS` gave them by default,
so the audit table grows until it holds a year. docs/retention.md has a
sizing guide. To keep the earlier behaviour set
`ARTIO_ORCHESTRA_AUDIT_RETENTION_DAYS=30` on the outcome consumer (chart:
`master.retention.auditDays: 30`), or the value you had set in
`ARTIO_ORCHESTRA_RETENTION_DAYS`, which no longer affects the audit log.

Both schema changes apply when the first v1.6.6 process starts, and v1.6.5
processes then refuse to start against the database. Let a running
`evidence-archive export` finish first. The audit migration locks the audit
table while it links the existing records as they stand. The service account
of an `s3://` archive needs `s3:ListBucket` for `audit-log verify`.

## v1.6.5 — 2026-12-22

### Security: a sandbox where bubblewrap cannot apply `--disable-userns` is used once a nested user namespace is proven harmless (pentest round 5, R5-1)

bubblewrap applies `--disable-userns` by setting `user.max_user_namespaces`
inside the sandbox. Where `/proc/sys` is read-only it cannot, and on v1.6.4
that failed the whole startup probe: a working capability-dropped sandbox
was reported unavailable, so a non-root Agent ran `LOCAL_POD` jobs one at a
time (or refused to start under `ARTIO_ORCHESTRA_LOCAL_ISOLATION=required`),
and a root Agent's jobs ran outside the sandbox. It failed closed: the
Agent never claimed isolation it did not have.

- The probe tries the sandbox with `--disable-userns` first and uses it
  wherever it works. Where it does not, it runs the sandbox without it and
  proves, from inside a sandbox shaped like a job's (a private root under a
  tmpfs, a secret file under an empty one), that a nested user namespace
  regains nothing: as `unshare -U -r` would, it makes a nested user and
  mount namespace and tries `umount -l` on the private root and the secret
  file and a non-recursive bind of their parent over the private root. The
  sandbox is used only if the nested namespace cannot be made or every
  attempt fails (the kernel locks the sandbox's mounts). Otherwise isolation
  is unavailable, as before.
- One startup line names the protection in force:
  `LOCAL_POD sandbox, nested user namespaces: ...` (bubblewrap refuses
  them; they cannot be created; or they cannot unmount or bind around the
  job's view, with the reason `--disable-userns` could not be applied).
  bubblewrap before 0.8, which has no `--disable-userns`, now gets the same
  proof rather than none.
- Tests (`tests/unit/test_local_pod_isolation.py`):
  `test_a_sandbox_that_cannot_disable_userns_is_used_once_a_nested_userns_is_proven_harmless`
  runs a bubblewrap that rejects `--disable-userns` as a read-only
  `/proc/sys` does, checks the verdict (available for a non-root Agent;
  sandboxed but not isolated for root) and the startup line, then runs a
  job in that sandbox that tries to unmount its view directly and from a
  nested user namespace and to read another run's token and the secret. It
  fails on v1.6.4, which reports no sandbox.
  `test_the_probe_falls_back_to_a_proven_nested_userns_check_where_disable_userns_fails`
  and `test_the_nested_userns_check_passes_only_when_nothing_is_revealed`
  cover the decision everywhere. CI runs the first as the runner's non-root
  user and again as root under `sudo`, required in both, with no skips.

## v1.6.4 — 2026-12-22

### Security: a LOCAL_POD job's sandbox drops every capability; an Agent running as root never claims isolation (pentest round 4, R4-1)

bubblewrap keeps every capability for a job whose uid in the sandbox is 0,
which it is when the Agent runs as root. Such a job could `umount -l` the
tmpfs over its private root and the empty file over the Agent's secret
file, then read another run's workload token and the secret. The images and
the chart run the Agent as uid 10001, where bubblewrap grants no
capabilities.

- Every job's sandbox passes `--cap-drop ALL`, and `--disable-userns` where
  bubblewrap has it (0.8 and later), so a job cannot make a nested user
  namespace either. The startup probe runs the same sandbox and checks from
  inside it that the effective, permitted, inheritable, ambient and bounding
  capability sets are empty and `no_new_privs` is set. If they are not,
  isolation is reported unavailable.
- An Agent running as root (euid 0) never reports isolation as available. A
  capability-dropped root job can no longer unmount its view, but it is
  still root on the host's files and devices, raw disks included. The Agent
  keeps the sandbox for its jobs, runs `LOCAL_POD` jobs one at a time, warns
  loudly at startup, and refuses to start as root under
  `ARTIO_ORCHESTRA_LOCAL_ISOLATION=required`. README, SECURITY.md and the
  chart's values say so.
- Tests (`tests/unit/test_local_pod_isolation.py`):
  `test_a_root_launched_job_cannot_unmount_its_sandbox_or_read_another_runs_token`
  runs, as root, a sandboxed job that tries `umount -l` on the Agent's secret
  file and its private root, directly and from a nested user namespace, and
  then reads another run's token and the secret.
  `test_the_sandbox_drops_every_capability` checks the arguments `wrap()`
  builds, and `test_a_root_agent_never_reports_isolation_as_available`
  checks the startup verdict and the refusal. All three fail on v1.6.3. On
  v1.6.3 the job unmounted both and read both.
- CI runs the isolation tests as the runner's non-root user with
  unprivileged user namespaces allowed, and they cannot skip there
  (`ARTIO_ORCHESTRA_TEST_REQUIRE_ISOLATION=1`). It now also asserts that the
  user is not root, and runs the root tests under `sudo`
  (`ARTIO_ORCHESTRA_TEST_REQUIRE_ROOT_SANDBOX=1`).

## v1.6.3 — 2026-12-22

### Fixed: scheduled runs and retries receive their vault workload token; a refused token fails one run, not the Agent

The SP1 demo failed on its cron-scheduled reverse job on v1.6.2, and the
Agent exited.

- The dispatch codec dropped `schedule_instance_id`, `attempt_id`,
  `attempt_number` and `parent_attempt_id` when it decoded a dispatch, so the
  Agent re-derived the run id from the message id. The Master mints a run's
  identity token for the run id it scheduled. Runs whose id the Master sets
  explicitly (time, file-watch, event, dependency and resource triggers, and
  every retry) were therefore refused as "minted for another run". Manual
  runs agreed only by chance, because their run id is derived from the
  message id. The codec now carries all four fields, so the run identity
  the Agent binds the token to, journals and reports in its outcomes is
  the one the Master scheduled.
- When a run's identity is refused while it starts, or when its spot
  fallback re-opens the identity, the Agent now fails that run and keeps
  serving. This covers a token minted for another run, one already
  delivered, one that expired, an exchange the Agent cannot make, or any
  other `ValueError` from its credential factory. The run is reported
  FAILED with the reason, the refusal is audited as before, the run is
  journalled as completed and its dispatch is acknowledged. Before, the
  error propagated out of `WorkConsumer.process_once` and the Agent process
  exited.
- Tests (`tests/unit/test_run_identity_every_trigger.py`) cover each trigger
  kind through the Master's own code path: cron and time, file watch,
  event, manual run request, rerun or retry (attempt 1 of a scheduled run),
  spot-preemption fallback, and a dispatch redelivered to the next Agent.
  Each goes through the real Dispatcher with an artio-vault broker and the
  Avro codec to a WorkConsumer that verifies the token. Further tests check
  that a mismatched token fails only its run (FAILED outcome, audit line,
  journal entry, acknowledged) and the next dispatch runs, and that a
  refusal on the spot fallback fails only that run. On v1.6.2, ten of the
  eleven fail; the manual-run test passes, as the demo showed.

## v1.6.2 — 2026-12-21

### Security: an unisolated LOCAL_POD job cannot read the Agent's process

Pentest round 2, E-1 fallback mode. Where bubblewrap isolation is
unavailable, LOCAL_POD jobs run one at a time as the Agent's user; the
environment allowlist kept the Agent's settings out of a job's environment,
but a same-user job could still read the Agent's `/proc/<pid>/environ` (the
environment the Agent was started with, including any secret given there
under `-allow-env-secrets`), `maps` and `fd/*`, and its `mem` where Yama
does not restrict ptrace.

- On Linux the Agent marks itself non-dumpable (`prctl(PR_SET_DUMPABLE, 0)`)
  first thing at startup, before any setting is read, and again whenever its
  LOCAL_POD driver is built. The kernel then owns its `/proc/<pid>` files as
  root and refuses a same-user process its `environ`, `mem`, `maps`, `fd/*`
  and ptrace. A job's own `/proc/self` is unaffected (`execve` makes it
  dumpable again). The Agent starts no other long-lived process; if the
  kernel refused the call the Agent would not start.
- Once its settings are read into memory, the Agent removes every
  `ARTIO_ORCHESTRA_*` and `ARTIO_*_FILE` variable from its own environment,
  so nothing it starts can inherit them whatever the allowlist.
- A job starts in a new session with stdin from `/dev/null` and no file
  descriptor of the Agent's beyond its own stdout and stderr pipes
  (`close_fds`, explicit).
- Operators: the Agent is no longer core-dumped, and `py-spy` or `gdb` needs
  `CAP_SYS_PTRACE` to attach to it.
- Tests (`tests/unit/test_local_pod_isolation.py`): a separate Agent process,
  wired as the Agent wires itself on a host whose bubblewrap probe fails,
  starts a job that tries the Agent's `/proc/<pid>/environ`, every
  `task/*/environ`, `maps`, `mem` and `fd/*` (all refused), reads its own
  `/proc/self/environ` (allowed; it is dumpable), and finds only fds 0-2,
  stdin on `/dev/null` and its own session. On v1.6.1 the job read the
  Agent's environment, maps and open files and inherited the Agent's stdin.
  A second test checks the Agent is non-dumpable before it reads a setting
  and that its settings are gone from its environment before it runs.

### Fixed: ci.yml named one required check where branch protection has seven

- The comments in `.github/workflows/ci.yml` called `ci-required` "the one
  status check branch protection requires". Branch protection on `main`
  requires `ci-required` and the six `security-scan` checks of
  `security.yml`; the comments now say so and name them.

## v1.6.1 — 2026-12-21

### Fixed: the release publishes every chart when GHCR is slow to serve a manifest

- v1.6.0's Release workflow published the Master and Agent images (signed)
  and the Kafka chart, and failed on the next chart with `failed to perform
  "Tag" on destination: sha256:…: not found`. Helm 4 pushes a chart's
  manifest by digest and then reads it back to tag it, and GHCR answered
  that read with "not found" for a manifest it had stored (the manifest was
  served moments later; four attempts failed the same way on one chart or
  another). The charts job now finishes that step itself when it happens:
  `ci/oci-tag.sh` waits until the registry serves the manifest, checks its
  bytes against the digest, and PUTs it under the version tag, as an image
  push does; the chart is then signed by digest as before. Any other push
  failure still stops the release. Tests (`tests/release/test_oci_tag.py`)
  run it against a registry that answers "not found" for a stored manifest's
  first reads, serves wrong bytes, never serves it, or needs GHCR's token
  exchange (the credential is never printed or put on a command line), and
  check that only https is used outside the test's loopback registry.
- v1.6.1 is v1.6.0 with that fix: use v1.6.1's images and charts.

## v1.6.0 — 2026-12-21

### Security: a LOCAL_POD job cannot read another run's credentials or the Agent's secrets

Pentest 2026-12-21, finding E-1 (High). LOCAL_POD jobs ran as the Agent's
user with the Agent's whole environment: a job read a concurrent run's vault
workload token from the shared 0700 credential root, and the paths of the
Agent's own secrets from its environment.

- A job's environment is its own plus an allowlist of the Agent's host
  variables (`PATH`, locale, `TZ`, the egress proxy, CA bundle, Java/Spark/
  Hadoop homes); none of the Agent's `ARTIO_ORCHESTRA_*` settings, DSNs or
  secret file paths. `ARTIO_ORCHESTRA_JOB_ENV_ALLOWLIST` (chart
  `agent.jobEnvAllowlist`) adds names or `PREFIX*`; the Agent's own settings
  are refused. **Changed:** a job no longer sees variables from
  `agent.extraEnvFrom` unless they are allowlisted.
- On Linux with bubblewrap and unprivileged user namespaces, each job runs
  in its own user, mount, PID and IPC namespaces: the Agent's private roots
  (new `ARTIO_ORCHESTRA_LOCAL_PRIVATE_DIRECTORY`, default
  `$TMPDIR/artio-orchestra-private-<uid>`, where credential, workload-token
  and governance directories are now made; the identity-exchange directory;
  the job log directory; `ARTIO_ORCHESTRA_LOCAL_PRIVATE_ROOTS`) show only the
  run's own entries, the Agent's secret files read as empty, and `/proc`
  shows only the job's processes. Probed once at startup.
- Where that is unavailable the Agent warns loudly at startup and runs
  LOCAL_POD jobs one at a time; `ARTIO_ORCHESTRA_LOCAL_ISOLATION=required`
  (chart `agent.localIsolation`) refuses to start instead. Production
  guidance: a Kubernetes pod per run.
- CI installs bubblewrap, allows user namespaces and requires the isolation
  tests to run (`ARTIO_ORCHESTRA_TEST_REQUIRE_ISOLATION=1`).

### Security: the Agent verifies a run's identity token before it uses any claim

Pentest 2026-12-21, finding E-2. The Agent read an `oidc-exchange:jwt:`
handle's claims without checking its signature: an unsigned handle naming
`artio-vault` was written to the run's token file and audit-logged as
delivered, with the attacker's subject, run and purpose; a genuine token was
delivered to any run; and the same token any number of times.

- The Agent verifies the token first: RS256 under one of the Master's issuer
  public keys (new on the Agent: `ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL` and
  `ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE`; chart
  `agent.identityExchange.issuer`), `iss`, finite `exp`/`nbf`/`iat`, `jti`.
  Without the keys the Agent warns at startup and refuses every run
  dispatched with such a token.
- The token is bound to the run: `project`, `job`, `run_id`, `attempt_id`
  and `agent` must be the plan's and this Agent's.
- A token's `jti` is delivered to one dispatch only (a spot-preemption
  fallback of the same dispatch is the same run): new journal table
  `agent_workload_tokens`, shared by the Agent's replicas, rows kept until
  the token's `exp` and deleted after it. `deploy/postgres/bus-agent-grants.sql`
  grants the Agent's role on it.
- Nothing a token claims is delivered or logged until it verifies: a refusal
  is audited with a fingerprint of the token and the plan's own ids. The
  cloud exchange path verifies the same way before any token service is
  called.

### Security: a file-watch marker is read only from the watch directory, and its keys cannot collide

Pentest 2026-12-21, finding E-8. A control file (`marker: json`) that is a
symlink was followed, so `feed.ctl -> /etc/...` put an outside file's values
into the job's environment; and two keys naming one parameter (a key given
twice, or `run-mode` beside `run_mode`) kept one of the values silently. The
Agent now opens a marker with `O_NOFOLLOW`, reads it only if it is a regular
file of at most 1 MiB directly in the watch directory, and refuses duplicate
and colliding keys. The marker is read when the run is released; a refused
one does not release it, and the dispatch is reported SKIPPED with the reason.

### Security: always direct however the address is written (B-07)

- The always-direct check read the destination only as the URL parser does,
  so `http://2852039166/`, `http://0xa9fea9fe/`, `http://0251.0376.0251.0376/`,
  `http://169.254.43518/` or `http://[64:ff9b::a9fe:a9fe]/` (169.254.169.254
  to a resolver that reads the host as inet_aton does, or through NAT64) was
  proxied. egressproxy (own links, the OIDC JWKS fetch, cloud token exchange,
  the Spark runner) and the Java runner's `ProxyRule` now read a host of one
  to four numeric parts as inet_aton does and an address in `64:ff9b::/96` as
  the IPv4 address it embeds, for always-direct; `docs/proxy-conformance.json`
  (153 cases, artio-ingest's) has the new cases, and every copy passes them.
- `ProxyRule` took a URL whose host `java.net.URI` does not read as a server
  name (`https://1.2.3/`) for direct; it now takes the host from the
  authority, as the JDK's own selector does.
- The job's JVM: `http.nonProxyHosts` also lists the decimal and two-part
  forms of 169.254.169.254, 169.254.170.2, 169.254.170.23 and 127.0.0.1 (which
  the JDK reads as those addresses), their NAT64 forms and the full IPv6 form
  of the AWS metadata addresses. inet_aton's hex and octal forms cannot be
  named by a pattern without matching ordinary names; the JDK does not read
  them as addresses, and the job's JVM proxies them (the runner tests list
  each such case).
### Security: bearer tokens and trusted proxies parsed strictly; a shorter JWKS revocation window

Pentest 2026-12-21, findings E-9, E-10 and E-11.

- A bearer token whose header or payload decodes to JSON that is not an
  object (an array, a number, a string, `null`) is `malformed bearer token`,
  401; it made the Master answer 500. `NaN` and `Infinity` are not JSON and
  are refused.
- `exp`, `nbf` and `iat` are finite numbers no later than the year 9999; an
  `exp` more than 24 hours away is refused (an `exp` of Infinity or in the
  year 33658 was accepted), as is an `iat` more than five minutes ahead.
- `ARTIO_ORCHESTRA_TRUSTED_PROXIES` is parsed strictly: an entry with host
  bits set is refused (`127.0.0.1/0` was read as `0.0.0.0/0`, trusting every
  caller's identity headers), and a `/0` network needs
  `ARTIO_ORCHESTRA_TRUSTED_PROXIES_ALLOW_ANY=1`.
- `ARTIO_ORCHESTRA_OIDC_JWKS_MAX_STALE_SECONDS` defaults to 3600 (it was
  86400; 604800 stays the maximum, and the chart's schema now says so), so a
  revoked key outlives a blocked JWKS refresh by at most an hour by default.
  `/metrics` reports `artio_orchestra_oidc_jwks_age_seconds`,
  `artio_orchestra_oidc_jwks_cache_seconds` and
  `artio_orchestra_oidc_jwks_max_stale_seconds`; docs/AUTHENTICATION.md
  states the revocation window.

### Changed: one proxy rule, tested against the estate's shared vectors

- Every part of Orchestra that reads the proxy variables now reads them by
  the estate's one rule, artio-ingest's `docs/PROXY.md`, and passes its test
  vectors. `docs/proxy-conformance.json` is a copy of artio-ingest's;
  `ci/check.sh` fails when the copy differs from artio-ingest's `main` (or
  from `ARTIO_INGEST_PROXY_VECTORS_REF`) or cannot be read. The rule is
  `artio_orchestra_identity.egressproxy`, used by own links (notification
  delivery, the Agent, the evidence CLI), the OIDC JWKS fetch and cloud token
  exchange (which read urllib's own rule before) and the Spark runner (the
  image carries the module beside the runner); the Java runner's `ProxyRule`
  is its JVM port. `tests/unit/test_proxy_conformance.py` and
  `tests/runtime/test_proxy_conformance_jvm.py` run all 129 vectors through
  each: egressproxy and own links as the Python runtime, the Spark runner's
  decision and the Java runner's `ProxyRule` as the JVM runtime, and the -D
  options both runners hand a job's JVM through the JDK's own
  `DefaultProxySelector`.
- What changed against the rule: the upper-case spelling wins (own links and
  both runners read the lower-case one first), and both spellings set and
  different is refused; `HTTP_PROXY` is read for http destinations (it was
  ignored) and never carries an https one; a bare `host:port` proxy is
  `http://host:port` (it was refused); an `https://` proxy is refused for own
  links, as for the runners (Python's clients and the JVM reach a proxy in
  clear); a malformed `NO_PROXY` entry is refused at startup, naming the
  variable and the entry's position, even without a proxy (entries were
  skipped or guessed at); `.name` and `*.name` match only the names under it,
  not the name itself; a name entry never matches an IP-literal destination;
  `NO_PROXY` ports are honoured for `IP:port` and `[IPv6]:port`, with leading
  zeros ignored. Always direct now includes `fe80::/10` with a zone,
  `fd00:ec2::23`, IPv4-mapped loopback and link-local addresses,
  `kubernetes.default`, `kubernetes.default.svc` and the names under it (the
  Spark runner's bare `kubernetes` is gone), and `KUBERNETES_SERVICE_HOST`
  compared as an address when it is one.
- The recorded and logged proxy is `http://host:port`, credentials shown as
  `REDACTED` (it was `host:port`), and both proxies
  (`https:<a> http:<b>`) when `HTTPS_PROXY` and `HTTP_PROXY` differ.
- The runners hand a job's JVM `-Dhttp.proxyHost`/`-Dhttp.proxyPort` from
  `HTTP_PROXY` beside the https pair, with the port always written. Their
  `http.nonProxyHosts` no longer widens `NO_PROXY`: an entry with a port was
  listed without it (that host went direct on every port) and `.name` was
  listed as the bare name too; now `.name` is `*.name` only, and an entry the
  JVM cannot express (a port, an IPv6 network, an IPv4 network off an octet
  boundary) is left out, so the job's JVM proxies it, and named in the
  warning. The Java runner's own download follows the rule exactly through a
  `ProxySelector` instead of those properties.

### Fixed

- The UI's test-only `jsdom` is 31.3 (was 25.0), which takes `parse5` to
  8.1.1, past GHSA-wp8c-jm64-5g84 (a denial of service in parse5 7.x that
  osv-scanner now reports). Nothing shipped uses either; the operations
  tests match button names without depending on the space jsdom 25 put
  between inline elements.
- Version strings name the release. `pyproject.toml`, the UI's
  `package.json`/`package-lock.json`, all four Helm charts' `version`, the
  overlays' Master and Agent image tags and the Master API's OpenAPI version
  sat at 0.1.0 through v1.5.0; they are 1.5.0. `ci/check_versions.py` (run
  by `ci/check.sh`) fails when any of them, or the Master and Agent charts'
  `appVersion`, differs from CHANGELOG.md's latest `## vX.Y.Z` heading, or
  when a tagged HEAD differs from it. The release workflow no longer
  overwrites the Kafka and PostgreSQL charts' `appVersion` (the upstream
  software's version) with Orchestra's.
- `SECURITY.md` no longer says there are no tagged releases.

### Documentation

- The Spark runner README and `SECURITY.md` state that a Spark job's egress
  proxy credential, handed to the driver and executors as `HTTPS_PROXY`
  from the run's Secret, is readable by the job's code: it is the job's own
  credential. Issue one proxy account per job.
- `ci/check.sh` needs network access (PyPI for ruff, npm for the UI, the
  Apache Airflow chart repository for `helm dependency build`).

## v1.5.0 — 2026-12-21

### Changed: base images at their current builds

- Every image's build and runtime bases are pinned to the current build of
  the same tag: `debian:13-slim` (the build stage of the Master, Agent, SQL
  and Spark runner images, and the Python runner's base) moves to
  `sha256:faa19aad…d48979`, and `eclipse-temurin:17-jdk-noble` (the Java
  runner's build stage) to `sha256:e1023fef…59066c4`.
  `gcr.io/distroless/python3-debian13:nonroot`,
  `gcr.io/distroless/java17-debian13:nonroot` and `node:22-slim` were
  already at their current builds.

### Spark jobs reach the site's egress proxy

- The Spark runner hands `HTTPS_PROXY`/`https_proxy` and `NO_PROXY`/`no_proxy`
  to the driver and the executors as environment, as `-Dhttps.proxyHost`,
  `-Dhttps.proxyPort` and `-Dhttp.nonProxyHosts` in
  `spark.driver.extraJavaOptions`/`spark.executor.extraJavaOptions` (abfs
  uses these), and as `spark.hadoop.fs.s3a.proxy.host`/`.port` and
  `spark.hadoop.fs.gs.proxy.address` unless the connector's endpoint is in
  `NO_PROXY`. Before, the proxy stopped at the runner: the driver and the
  executors were not given it.
- Settings the job makes itself in `ARTIO_ORCHESTRA_SPARK_CONF_JSON` win and
  are warned about when they differ. Loopback, link-local/metadata and the
  Kubernetes API are always added to `NO_PROXY` and `http.nonProxyHosts`; the
  `spark-submit` pod gets no proxy. One warning names the proxy as
  `host:port`.
- A proxy URL with credentials reaches the pods only through the run's Secret
  (`secretKeyRef`); Spark configuration carries host and port only. A
  malformed or `https://` proxy value fails the run with exit status 64,
  naming the variable.

### Notification delivery and the evidence CLI honour the site's egress proxy

- Own links (notification routes, `evidence submit --master`) now go through
  the proxy in `HTTPS_PROXY`/`https_proxy` (`http://` or `https://`;
  credentials in the proxy URL allowed, never logged or recorded), except for
  destinations named in `NO_PROXY`/`no_proxy`. `HTTP_PROXY` is not used. The
  link is a CONNECT tunnel; TLS stays end to end, certificate and hostname
  verified against the destination, never the proxy. Before, environment
  proxies were ignored, so a site that reaches Slack or PagerDuty only through
  a proxy could not deliver notifications.
- Every other own-link rule still holds through a proxy: https only, no
  credentials in the destination URL, redirects refused, and the destination
  name is still resolved locally and refused if any address is link-local or
  metadata. The check of the address actually connected to applies to direct
  connections only; through a proxy that address is the proxy's choice, so the
  delivery role logs a loud warning at startup naming the proxy (`host:port`),
  and the evidence CLI prints one when it uses a proxy.
- Each notification records whether its last delivery attempt went via the
  proxy: `via_proxy` and `proxy` (`host:port`) on the notification record and
  in `GET /projects/{project_id}/notifications` (the console shows it). The
  `notifications` schema component moves to version 2 (two added columns).
- A malformed proxy value (no `http://`/`https://` scheme, no host, a bad
  port, a path, query or fragment) stops startup with an error naming the
  variable, never the value.
- Loopback, link-local/metadata (`metadata.google.internal` included) and the
  in-cluster Kubernetes API (`KUBERNETES_SERVICE_HOST`) are always reached
  directly, whatever `HTTPS_PROXY` says. The Spark runner's Kubernetes API
  calls, which carry the pod's service-account token, never go through a proxy
  (before, `HTTPS_PROXY` without that host in `NO_PROXY` sent the token to the
  proxy).
- The Agent honours the same variables (a malformed value stops it at
  startup), warns once at startup that the address its proxy connects to
  cannot be checked, and records the proxy (`host:port`) on every final
  outcome; the Master keeps it on the run record as `proxy`, in
  `GET /projects/{project_id}/runs` and `.../runs/{run_id}` (`scheduler-state`
  schema component version 6: `scheduler_runs.egress_proxy`).
- The Java runner maps `HTTPS_PROXY`/`NO_PROXY` onto `https.proxyHost`,
  `https.proxyPort` and `http.nonProxyHosts` for its own artifact download and
  for the job's JVM, unless they are already set (an explicit `-D` wins and a
  disagreement is warned about), with one warning naming the proxy. The
  proxy's credentials are used for the runner's own download and never put on
  the job's command line. The JVM cannot use an `https://` proxy URL, so the
  Java runner refuses one at startup, naming the variable.

### Security: notification routes and the evidence CLI follow the own-link rule

- Notification routes (`ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS`: generic
  webhook, Slack, PagerDuty, email provider) carry Artio-held credentials, so
  their URLs must be `https://`, certificate and hostname verified. Plain
  `http` is allowed only to a literal loopback address (`127.0.0.1`, `[::1]`;
  not `localhost`) with `ARTIO_ALLOW_LOOPBACK_HTTP=1`. Credentials in the URL
  (`user:password@`) and link-local or cloud metadata addresses
  (169.254.0.0/16, fe80::/10, fd00:ec2::254) are refused. Delivery checks the
  routes at startup, naming the channel, and again on every send; it refuses
  redirects and, on a direct connection, checks the address it actually
  connects to after DNS resolution, so a name that resolves to a metadata
  address is refused at connect time (an egress proxy: see above). Before, any `http` URL was accepted, so
  a PagerDuty routing key could travel in clear.
- `python -m artio_orchestra_agent.evidence submit --master` follows the same
  rule before the key or the token is read, and refuses redirects, so the
  bearer token is never sent in clear or replayed to another host.
- `ARTIO_ORCHESTRA_OIDC_JWKS_MAX_STALE_SECONDS` must be a finite number of
  seconds greater than 0 and at most 604800 (7 days); the Master refuses to
  start otherwise, naming the variable. `inf` used to be accepted, which
  trusted a revoked key for as long as the identity provider was down.

### Security: OIDC keys are fetched over https, checked, and not trusted forever

- `ARTIO_ORCHESTRA_OIDC_JWKS_URL` and `ARTIO_ORCHESTRA_OIDC_ISSUER` must be
  `https://`; the Master refuses to start otherwise (it accepted `http` to
  any host). A redirect that leaves https is not followed. Plain `http` is
  allowed only to a loopback address and only with
  `ARTIO_ALLOW_LOOPBACK_HTTP=1` (development; logged). The same rule now
  applies to Orchestra's identity issuer URL and identity-exchange endpoints,
  which accepted loopback `http` without the flag.
- A failed JWKS refresh keeps the last good keys only until they are
  `ARTIO_ORCHESTRA_OIDC_JWKS_MAX_STALE_SECONDS` old (default 86400; chart
  `master.auth.jwksMaxStaleSeconds`); after that every token is refused until
  a refresh succeeds. Before, a revoked key stayed trusted for as long as the
  identity provider was unreachable.
- A JWKS with two signing keys under one `kid` is refused whole (one used to
  overwrite the other), and RSA keys under 2048 bits are ignored.

### Security: a committed run's state is read only from its own run

The Agent used the `run-state.json` named in a job's stderr whatever run it
belonged to. It now takes it only when its `run_id` is the run the report
names, it is `<run_dir>/run-state.json` for its own `run_dir` (no symbolic
link), it was written after the execution started, and, for a governed
dispatch, the evidence bundle names the same run. Otherwise the outcome is
still `COMMITTED_PENDING` (rows must not be resent) and `state_unavailable`
says why the file was ignored.

### Security: the Spark runner waits for the driver and passes the run's credentials

- The runner no longer reports success while the driver runs: with
  `spark.kubernetes.submission.waitAppCompletion=false` it waits for the
  driver pod's terminal state and exits with the driver's status. Rehearsed
  on kind: a failing application submitted without waiting now fails the run.
- The run's vault workload token and cloud credential files reach the driver
  and executors through a per-run Secret mounted at
  `/var/run/secrets/artio-orchestra/run`, kept in step with the Agent's
  renewals and deleted when the run ends. The runner's service account needs
  `create`, `update` and `delete` on `secrets` for such runs.

### Security: evidence archive `verify` reports an archive that is behind

`verify` counts the records after the last archived segment and reports
`verified, NOT CURRENT: behind by N record(s)` (`current`, `behind` in
`--json`; gauge `artio_orchestra_evidence_archive_behind_records`). It exits
non-zero when a project is more than `--max-behind` records behind (default
10000, `ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_MAX_BEHIND`, chart
`master.evidenceArchive.verifyMaxBehind`) or, with `--require-complete`,
behind at all. It used to pass an archive missing any number of records.

### Security: Orchestra's own configuration is decoded strictly

- Every chart's values schema refuses keys it does not declare
  (`additionalProperties: false` on each described object), so a misspelt key
  fails `helm install` rather than leaving a setting at its default. Keys the
  charts read but the schemas did not declare are now declared, among them
  the PostgreSQL chart's `fullnameOverride`, which the kind smoke uses.
- A notification route with a key its type does not read (`routing-key`,
  `sevrity`) is refused at startup, naming the key.

### Security: the in-cluster PostgreSQL chart is hardened

`deploy/helm/postgres` (dev and smoke only; production uses an external
server) now:

- pulls `postgres:17-alpine` by its multi-arch digest (`postgres.image.digest`,
  and the same for the backup and restore-test images);
- runs the server, the backup and the restore test as uid/gid 10070 with the
  `RuntimeDefault` seccomp profile, a read-only root filesystem (emptyDirs for
  `/var/run/postgresql` and `/tmp`), all capabilities dropped and no privilege
  escalation. The uid changed from 70: an existing data volume from an older
  install needs its owner changed, or a fresh volume;
- mounts the password as a file (`POSTGRES_PASSWORD_FILE`, and `PGPASSWORD`
  read from the file in the backup jobs) instead of an environment variable;
- sets `automountServiceAccountToken: false`, and requests and limits for the
  backup and restore-test jobs (`postgres.backup.resources`,
  `postgres.restoreTest.resources`);
- mounts the TLS secret with mode 0440, so PostgreSQL accepts the private key
  when TLS is on.

The kind smoke passes with it.

### Security: the Java runner image is distroless

`runtime_images/java_runner` is now built on
`gcr.io/distroless/java17-debian13:nonroot` (Java 17, the platform's JDK;
the former image ran Java 21), pinned by digest: no shell, no
package manager, no perl and no dpkg (Trivy: 0 fixable). The entrypoint script
is replaced by `JavaRunner`, a small Java program with the same contract: it
fetches `ARTIO_ORCHESTRA_ARTIFACT_REF`, runs the job with `java -jar` or, with
`ARTIO_ORCHESTRA_JAVA_MAIN_CLASS`, `java -cp`, and exits with the job's status.
Differences: the job runs in a child JVM, HTTP redirects from HTTPS to HTTP are
no longer followed, and a failed download exits with status 1. CI now builds
the image and runs a mounted, a downloaded and a failing jar through it.

### Security: the JWKS is fetched at most once per interval, off the event loop

In `jwks` mode, a bearer token naming an unknown `kid` used to make the Master
refetch the JWKS on every request. It needed no valid signature, and the fetch
blocked the API's event loop for up to 5 s. Now:

- A refetch for an unknown `kid` happens at most once per
  `ARTIO_ORCHESTRA_OIDC_JWKS_MIN_REFRESH_SECONDS` (default 60; chart
  `master.auth.jwksMinRefreshSeconds`). Inside the interval the token is
  refused (`token signing key is unknown`) without a fetch. Only one fetch
  runs at a time.
- Token verification runs in a worker thread, so a slow identity provider
  delays only the requests that wait on it.
- A failed refresh keeps the last good key set. The JWKS URL must be `http`
  or `https`, and a document over 1 MiB is refused.
- A rotated signing key is accepted at the latest one interval after its
  first use.

### Changed: distroless runtime images

The Master and Agent images now run on distroless Python 3.13 (Debian 13),
pinned by digest. CI now tests Python 3.13 alongside the 3.11 floor.
(Distroless Python 3.11 is built only on Debian 12, and that base is no
longer refreshed: it carried 185 advisories with Debian fixes available,
where Debian 13 carries none.) They have no shell, no package manager and no pip. A multi-stage
build installs the services into a virtual environment
(`/opt/artio-orchestra`) and removes pip, setuptools and wheel before
copying it. The images carry no Python build tooling, which removes the
pip, setuptools, wheel and jaraco.context advisories. A Trivy scan of the
new images finds no advisory with a fix available (the previous
python:3.11-slim-bookworm images had 10, all in that tooling). The chart's commands
and probes were already exec-form Python, so nothing in the charts changes.

- Local jobs on the Agent run as argv in this image. `PYTHON` jobs and
  commands such as `["python", ...]` work. `SHELL` jobs need `/bin/sh` and
  `JAR` jobs need a JVM, and neither is in the image (the Agent image never
  had a JVM), so run them in a runtime image or on a managed runtime.
- `kubectl exec ... -- ls` no longer works. The operator quickstart shows how
  to read job logs with the image's Python.
- Pods now set `runAsUser`/`runAsGroup` 10001 (the image's user) explicitly.

### Changed: hardened Python and SQL runner images

The `runtime_images/python_runner` and `runtime_images/sql_runner` images no
longer carry pip, setuptools or wheel, and every base is pinned by digest.
Both now run Python 3.13 from Debian 13, the interpreter the Master and Agent
images ship (they were on `python:3.12-slim-bookworm`).

- **SQL runner:** distroless `python3-debian13:nonroot`, like the Master and
  Agent. A multi-stage build installs `psycopg[binary]` into a virtual
  environment and removes the installer before the runtime stage. The runner
  is one Python program, so the shell shim is gone: the entrypoint is the
  interpreter and `sql_runner.py` as argv. The image has no shell.
- **Python runner:** keeps `/bin/sh`, because its entrypoint is a shell
  script and `SHELL` and `CONTAINER` jobs (`["sh", "-c", ...]`) run in it. It
  is `debian:13-slim` with Debian's `python3`, which has no pip, setuptools,
  wheel or ensurepip. curl is gone: HTTP(S) artifacts are fetched with
  Python's `urllib` (`python -I`), and a failed download still stops the run
  before the job starts.
- A job that needs third-party Python packages brings its own image
  (`runtime_type: container`); the runners never installed packages for a job.
- Trivy, per image: SQL runner 389 advisories (6 fixable, 2 critical) before,
  261 with **0 fixable** and 0 critical after; Python runner 482 (6 fixable,
  2 critical) before, 323 with **0 fixable** and 0 critical after.
- The SQL runner image builds again from the repository root:
  `runtime_images/sql_runner/Dockerfile.dockerignore` sets its build context,
  which the repository's `.dockerignore` had narrowed to the Master and Agent
  inputs.
- CI builds both runner images and runs a real job in each: a query against
  PostgreSQL in the SQL runner, and a downloaded script and a shell command in
  the Python runner. It also checks that neither has an installer, that both
  run as 10001 and that the SQL runner has no shell.

### Changed: the Spark runner submits from the job's own Spark image

`runtime_images/spark_runner` ran `spark-submit` from its own copy of Spark
(`apache/spark:3.5.6-scala2.12-java17-python3-ubuntu`, tag-pinned, 1.8 GB,
pip included). Trivy found 10,010 advisories in it, 5,927 fixable and 75 of
those critical, nearly all in the jars Spark bundles and the Python packages
of that image; no Spark 3.5 release fixes the ones inside Spark's and
Hadoop's own jars. The image also did not build: the repository's
`.dockerignore` admits only the Master and Agent inputs.

- **One Spark per job.** The runner now runs `spark-submit` in a pod of the
  job's own image, `ARTIO_ORCHESTRA_SPARK_IMAGE`, which the driver and
  executors already run. The submitting Spark is the Spark that runs the job,
  whatever version the customer's image carries. The runner creates the pod
  through the Kubernetes API with its service account (TLS verified against
  the cluster CA), streams its log, and deletes it. The submit pod runs as
  `ARTIO_ORCHESTRA_SPARK_SERVICE_ACCOUNT`, the driver's account; the runner's
  own account needs `create`, `get`, `list` and `delete` on `pods` and `get`
  on `pods/log` (`runtime_images/spark_runner/README.md`).
- **A failed application fails the run.** `spark-submit` exits 0 when the
  driver fails, so a failed Spark job used to be reported as succeeded. The
  driver is now labelled with the submission's ID, and the runner exits with
  the driver's status. A submit pod that cannot start (for example
  `ErrImagePull`) fails the run at once, and a cancelled run deletes the
  driver as well as the submit pod.
- **Image:** distroless `python3-debian13:nonroot`, digest-pinned, the base
  of the Master, Agent and SQL runner images: no shell, JVM, Spark or pip,
  user 10001, entrypoint `python3 spark_runner.py` as argv. The shell shim is
  gone. A per-Dockerfile `Dockerfile.dockerignore` sets its build context.
  104 MB. Trivy: 261 advisories, **0 fixable**, 0 critical (all in the
  distroless Debian 13 base, shared with the other Python images).
- CI's `runner images` job builds it, checks user, no installer and no shell,
  and runs SparkPi on a kind cluster: the runner as a pod, `spark-submit` and
  the driver in Apache's Spark 3.5.10 (Java 17) image, digest-pinned. It
  checks the result, that a failing application fails the run with the
  driver's status, and that no submit pod is left.

### Removed: the `governance` extra

The optional `governance` extra named `xogtatech-governance-bindings==1.1.0`,
a package that is published nowhere. Anyone could have registered that name
on a public index and had it installed. The extra is gone, along with the
import that preferred such a package. `artio_orchestra_master.governance_bundle`
is the only parser for the governance bundle.

### Added: artio-run's run states — committed, evidence pending

artio-run now exits 3 when a run's rows committed and its checkpoint, evidence
or archive is still pending, and records the parts in `run-state.json`
(artio-ingest #64). Orchestra agrees with it. See docs/governance-handoff.md.

- **`COMMITTED_PENDING`**, a new run status. The Agent reports exit 3 with it
  for a governed dispatch or a job whose stderr carries artio-run's
  committed-run report; any other exit 3 is `FAILED`. It is never retried: no
  `RERUN` action or recovery-policy restart, no compensating job, no signal.
  Dependants wait (it meets no `SUCCESS`, `FAILURE` or `DONE` condition) until
  the run succeeds. `NOTIFY` actions on `FAILURE` and escalation channels are
  told, with what to do. The control file that released it is marked used.
- On the bus it is a new symbol of the outcome contract's status enum. That
  breaks the contract's compatibility with every earlier revision, so the
  schema baseline (`ci/schema-baseline.txt`) is reset to the revision that adds
  it: an approved compatibility reset (decision of 2026-12-20: there are no
  prior deployments). A Master or Agent built before this change cannot read
  an outcome that carries it; upgrade both together.
- **A missing bundle on exit 3 is accepted** for a governed run and shown as
  evidence pending, instead of "governed execution did not produce its
  evidence bundle". When artio-run's `run-state.json` can be read, the outcome
  carries its data, checkpoint and evidence states, `rows_must_not_be_resent`,
  what is pending and the guidance.
- **A bundle delivered later can be ingested**:
  `POST /projects/{project_id}/runs/{run_id}/evidence` takes the bundle from
  `artio-run evidence retry` and the Agent's attestation
  (`python -m artio_orchestra_agent.evidence sign|submit`). The bundle must be
  the run's (its events carry the run's dispatch id, and artio-run's run id
  when known); the outcome consumer verifies the signature against the key of
  the Agent that ran the job, imports it, and moves the run to `SUCCESS` at its
  original completion time. Anything else is refused (409/422) or quarantined.
- **Runs show their evidence**: the run API gains `evidence` — the evidence
  state, what is pending, artio-run's run state, and the bundle's `delivery`
  and `dq` (every verdict with its reason, including `indeterminate` and
  `not_applicable`). The Runs page shows it under each run, and the overview
  counts committed-pending runs. Run state is stored in the new
  `scheduler_runs.evidence_json` column (scheduler-state schema version 5).
- The Agent keeps the last 64 KiB of a job's stdout and stderr when it
  truncates them at 1 MiB, rather than only the first 1 MiB: a job reports how
  it ended last.

### Changed: the WORM evidence export streams write-once segments

The evidence archive no longer builds one NDJSON object from a project's whole
governance history on every export. `EvidenceSegmentExporter` replaces
`EvidenceWormExporter`:

- Records are read in archive-key order (the inserting transaction id, then a
  sequence shared by the three governance tables; new `archive_xid` and
  `archive_seq` columns) a page at a time, bounded by the PostgreSQL snapshot
  horizon so a late-committing transaction is never skipped. Each page becomes
  one hash-chained segment object; export memory is bounded by the page size,
  not the history.
- `evidence_archive_segments` is the index and durable cursor. A segment is
  planned before it is written and marked written after the sink accepts it,
  so an interrupted export finishes the same segment, to the same bytes, on its
  next run. A written segment is never written again. The old
  `evidence_archives` table is no longer created or written.
- An unchanged project is recognised by one index probe per table, without
  reading its history.
- `artio-orchestra evidence-archive export | verify | reconstruct` is the
  entry point, and the Master chart runs export and verify as CronJobs
  (`master.evidenceArchive`, off by default). Targets: `file://` (a
  WORM-capable volume) and `s3://` (Object Lock, compliance mode); the Master
  image now installs boto3 for the latter.
- `/metrics` gains per-project last successful export, backlog, failures and
  restore-verification result. See docs/retention.md.

## v1.4.0 — 2026-12-19

### Removed: compatibility with earlier Artio releases

Artio has no installed base to carry forward, so code that existed only for
earlier releases is gone:

- The `RAAGA_*` environment copier (`artio_orchestra_core.legacyenv`) and its
  import in the Master, Agent, core library and CLI.
- `ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN`, the old name of the PostgreSQL DSN.
- The start-up refusals of retired SQLite settings
  (`ARTIO_ORCHESTRA_STATE_DATABASE`, the registry and trend databases,
  `ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND`): nothing reads them, so they are
  ignored like any other unknown variable.

### Added

- Vault workload tokens: an `artio-vault` identity exchange profile
  (`oidc-exchange:<profile>`) has the Master sign a per-attempt RS256 token
  for the Artio vaults (`aud` `artio-custody` and `artio-keyring` by default,
  `sub` `<project>/<job>`, the run's `project`, `job`, `run_id`, `attempt_id`)
  with an optional `purpose` pinned as the `artio_purpose` claim. The Agent
  writes it to a 0600 file and gives the run `ARTIO_REVEAL_TOKEN_FILE`
  (and `ARTIO_ORCHESTRA_WORKLOAD_TOKEN_EXPIRES_AT`); the directory is removed
  when the run ends. Mint and delivery are audited with `jti`, subject,
  audience and purpose, never the token. The issuer accepts a list of
  audiences, and discovery lists `artio_purpose`. See
  docs/design/identity-exchange.md.
- `ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF` now carries just `oidc-exchange` for
  a run dispatched with an exchange identity, so the signed token in the
  dispatch handle never reaches a pod's environment or operator arguments.
- README "Supported platforms": where Orchestra runs, and the platform's
  on-premises floor, Cloudera Base on premises 7.3.1 SP3 (7.3.1.500 or later),
  tested up to 7.3.5.0, with its component table. CDP 7.1.9 and 7.3.1 before
  SP3 are not supported (Impala 4.0, Spark 3.4 or older); the path is an
  upgrade to 7.3.1 SP3.

## v1.3.0 — 2026-12-19

### Added

- `PUT /projects/{project_id}/jobs/{job_id}/registration` creates or updates a
  job and its schedule in one PostgreSQL transaction, each compared at the
  version its caller read (absent: it must not exist yet). Either both are
  written or neither is, so a refused schedule no longer leaves the old
  schedule dispatching the new job. A `registration_id` is kept with the
  schedule, and `GET` on the same path returns the job, the schedule, that
  id and the job's in-flight dispatch count, so a caller whose response was
  lost can tell whether its change holds. See
  [job onboarding](docs/job-onboarding.md#register-a-job-and-its-schedule-together).
- `deploy/postgres/bus-agent-grants.sql`: the privileges an Agent's role
  needs in the bus database on the PostgreSQL transport, and nothing more.
  An Agent on that role claims work, keeps its journal and reports outcomes,
  and is refused DDL, role changes and the Master's tables
  (`tests/integration/test_postgres_bus_least_privilege.py`).

### Changed

- The scheduler reads each schedule and its job from one repeatable-read
  snapshot, for its pass and for run requests, so a job and schedule changed
  together are never seen half old and half new.
- The Master creates the Agents' journal tables (`agent_executions`,
  `agent_managed_results`, `agent_consumer_retries`) in the bus database
  beside the bus's own, so its role can own the whole schema.
- The bus and the Agent's stores issue DDL only when one of their tables is
  missing. PostgreSQL refuses `CREATE ... IF NOT EXISTS` to a role without
  CREATE on the schema even when the table exists, so an Agent on a
  least-privilege role previously failed at start.

## v1.2.2 — 2026-12-18

### Added

- Charts: `postgresTls.caSecretName` (and `caSecretKey`, default `ca.crt`)
  in the master and agent charts mounts a PostgreSQL CA read-only at
  `/var/run/artio-orchestra/postgres-ca/ca.crt` in every container that holds
  a DSN, so the DSN can use `sslmode=verify-full`. Unset, the charts render as
  before.

### Changed

- cryptography 51.0.1 (the supported range is now `>=50,<52`) and, for
  development, pytest 9.2.0, for published advisories.
- Console toolchain: vite 6.4.6, vitest 4.1.12.

## v1.2.1 — 2026-12-16

### Fixed

- Installing the package from the full-source download failed with
  `package directory 'ci' does not exist`, because that download leaves CI
  files out and the schema compatibility check lived under `ci/`. The check
  is now part of the CLI package (`artio_orchestra_cli.schema_compatibility`,
  run by `artio-orchestra schema validate`); `ci/check_schema_compatibility.py`
  stays as a thin wrapper for `ci/check.sh`.
- The master and agent charts default their image tag to the chart's
  `appVersion` (`{{ .Values.<chart>.image.tag | default .Chart.AppVersion }}`)
  instead of a hard-coded `0.1.0` that no registry holds. The release workflow
  already packages each chart with `--app-version` set to the release, so a
  published chart pulls the image it was released with; in the source tree
  `appVersion` is the latest release, `1.2.1`. `image.tag` still overrides it,
  and the on-prem overlay no longer pins `0.1.0`.

## v1.2.0 — 2026-12-13

### Upgrade notes

- **Breaking: secrets are read from files by default.** A secret supplied as a
  plain environment variable is now refused at startup, with an error naming
  the variable and its `_FILE` form. Move each one to an owner-only file and
  set `NAME_FILE` to its path: `ARTIO_ORCHESTRA_POSTGRES_DSN` (and the older
  `ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN`), `ARTIO_ORCHESTRA_BUS_DATABASE` and
  `ARTIO_ORCHESTRA_JOURNAL_DATABASE` when the DSN carries a password,
  `ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD`, `ARTIO_ORCHESTRA_OIDC_HMAC_SECRET`,
  `ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS` and
  `ARTIO_ORCHESTRA_LIVECHECK_VAULT_TOKEN`. The Helm charts already do this;
  a deployment of its own must change. **To keep the old behaviour for now:
  pass `--allow-env-secrets` or set `ARTIO_ALLOW_ENV_SECRETS=1`** (each
  variable is then accepted with a warning).
- `--require-secret-files` and `ARTIO_REQUIRE_SECRET_FILES` are accepted as
  aliases of the new default and win over the opt-in when both are set.
- Variables a library reads by itself, such as libpq's `PGPASSWORD` or a cloud
  SDK's credentials, are outside Orchestra's reach and unchanged.
- The Helm charts mount every secret as a file with `defaultMode: 0400` and set
  the pods' `fsGroup` (new values `master.fsGroup` and `agent.fsGroup`, 10001)
  so the non-root image can read them. The Kafka Secret keeps its keys; it is
  no longer used through `envFrom`.

### Changed

- Secrets are read through one helper, `artio_orchestra_core.secretenv`, which
  checks a secret file's type, size and permissions and removes a secret
  variable from the process environment once it has been read, so jobs the
  Agent starts do not inherit it.
