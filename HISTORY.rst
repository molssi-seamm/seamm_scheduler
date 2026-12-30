=======
History
=======
2026.12.30 -- Copying back a job that archived its loops
    * A remote job's files copied back while it ran could leave older copies of the
      iteration folders that the job later packed into ``seamm_iterations.zip``, and
      those would be shown instead of the final files. They are now removed once the
      job there has the zip and no longer the folders. Files that are only here stay.

2026.12.3 -- The JobServer's ssh no longer hangs on a dead connection
    * The JobServer's commands to a cluster over ssh (sbatch, squeue, sacct,
      scancel) now use the task layer's ssh options (BatchMode, ConnectTimeout=30,
      ServerAliveInterval=15, ServerAliveCountMax=4, ClearAllForwardings) and give
      up after 300 s. Before, one command hanging on a dead connection held up the
      JobServer's polling of every job, and every kill, until TCP gave up, which
      could take hours. A command that is given up counts as a failed poll and is
      tried again on the next cycle.
    * Copying a job's directory to and from the cluster gets the same options, so
      that a dead connection is noticed within about a minute, but no time limit.
    * No port forwards from ``~/.ssh/config`` are set up for these commands.

2026.11.20 -- Removing a finished job's remote directory
    * New on the stagers: ``missing_here()`` lists the files of a job's remote
      directory that are not the same in its local directory, and
      ``remove_remote()`` removes the remote directory only when there are none.
      Files a hook consumes after the copy back can be left out of the check
      (``ignore``).
      The JobServer (seamm-jobserver 2026.11.20) uses them to remove a finished
      job's directory on the remote host after copying it back.
    * A queue section can set ``keep_remote_wdir = yes`` to keep those directories.

2026.11.14 -- Resubmitting jobs that reached their time limit
    * A queue section can give ``timeout_resubmits``: how many times the JobServer
      resubmits a job that reached its time limit, to resume from its checkpoint.
      The default, 0, marks such a job "error" (seamm-jobserver 2026.11.14), so a
      time limit caps what a job spends.

2026.11.8 -- The size of queued tasks; one task per bundle documented
    * A queue section (``tasks = queue``) can give the size of each task sent to it:
      ``task_ntasks`` (MPI ranks) and ``task_mem_per_cpu`` (memory per rank, e.g.
      ``8G``). Without them a task keeps its program's default.
    * The documentation now says what happens without ``bundle_tasks`` or
      ``bundle_walltime``: each task is a batch job of its own, paying the job's
      start-up for every task. Set one of them to pack small tasks together.

2026.11.4 -- Whether a job's remote directory exists
    * New ``remote_exists()`` on the stagers tells whether a job's directory is already
      on the remote host (always true for the local stager), so that the JobServer can
      resume a resubmitted job there without staging its local copy in again.

2026.10.24.1 -- Bugfix: a TaskServer submit could fail when several ran at once
    * Several submits to a new TaskServer queue at the same moment could fail one
      of them with "database is locked" (about 1 in 30, seen in a release test): they
      raced to set the queue's journal mode. That step now waits for the others.

2026.10.24 -- The user's jobs can be listed by name and QOS
    * New: list_jobs(qos) lists the names of the user's queued and running jobs,
      optionally only those in one QOS (squeue --qos), since sites limit a user's
      jobs per QOS. seamm-exec uses it to count against max_queued_tasks per QOS
      and to share it fairly between jobs.

2026.10.21 -- Why a poll of SLURM failed is logged
    * When squeue or sacct cannot be asked -- ssh down, the controller not answering
      -- the poll is marked as failed, as before, and now the command, its exit code
      and its error are logged too. A long outage is logged once, not at every poll,
      and the log says when the command works again.

2026.10.10 -- Two guards on bundle walltimes in a target section
    * estimate_scale and min_task_walltime are target-section keys for the task
      layer (seamm-exec 2026.10.10.3): a multiplier on each task's estimate and the
      least walltime each task gets in its bundle. Like the other task-layer keys,
      they are not passed to the scheduler as directives.

2026.10.7 -- Internal: every key of a target section documented
    * ``seamm_scheduler.config``'s module documentation describes each key of a
      JobServer's ``<root>/<name>.ini`` section: where the flowchart runs, the
      JobServer's behaviour, the submission directives and their portable
      spellings, the task layer's keys, and the ``.limits`` companion.
    * Requires Python 3.12.

2026.10.5 -- The TaskServer: a queue for a machine without one
    * ``seamm-taskserver`` shares one machine's cores and memory among everything
      SEAMM runs on it -- the calculations of several flowcharts, and the flowcharts
      themselves -- like a small queueing system: ``submit``, ``status``, ``cancel``,
      ``queue``, ``config``. There is nothing to keep running; each job has a runner
      of its own, so restarts and upgrades never touch running jobs. Time limits do
      not count a sleeping laptop's sleep. Memory is enforced: a job using far more
      than it asked for is stopped, and the newest job when the machine runs low.
      The capacity is in ``<root>/taskserver.ini`` (by default the physical cores
      and half the memory). See the new TaskServer page.
    * The ``seamm`` scheduler drives the TaskServer exactly as SLURM and PBS are
      driven, locally or over ssh with the job's files staged, for the JobServer
      (``type = queue``, ``scheduler = seamm``) and for a flowchart's calculations
      (``tasks = queue``). Flowcharts take no cores and never hold up their own
      calculations; their memory charge can exceed the capacity, capped by the
      JobServer's ``max_concurrent_jobs``.
    * ``max_walltime`` in a queue section: the longest time a retry may ask for.
    * Bugfix: copying a job back now removes stale database logs (and a parallel
      loop's finished ``loop_entry.db``) in subdirectories too; with macOS's rsync
      only those at the top of the job were removed.
    * Requires psutil.
2026.10.4 -- Bugfix: stale database logs after copying a job back; timeouts
    * Copying a job's directory back from a cluster could leave an old SQLite log
      (``seamm.db-wal``) from an earlier copy beside the job's newer database, and
      SQLite replayed it over the database, so the job looked as it was earlier
      (e.g. with fewer table rows). The log files (``-wal``, ``-shm``,
      ``-journal``) are now made to match the other copy, in both directions; no
      other file or directory is deleted.
    * ``JobStatus.timed_out`` says whether the queue stopped a job for running past
      its time limit (SLURM ``TIMEOUT``; PBS exit status -29 or a "walltime ...
      exceeded" comment).

2026.10.3 -- PBS validated on a real site; flowcharts as batch jobs on any scheduler
    * PBS was validated on a real OpenPBS 23.06 site: dependencies are passed as
      ``-W depend``, the job starts with a ``cd`` into its directory (PBS starts
      jobs in the home directory), ``export = ALL`` becomes ``-V``, finished jobs
      are found again after a restart (``qselect -x``), and a garbled ``qstat``
      reply is a failed poll rather than "no jobs".
    * The resources of a job or bundle are merged into the section's ``select``
      chunk, so the section's memory is kept; SLURM spellings in a PBS section
      (``ntasks``, ``mem``, ``time`` ...) are translated rather than dropped.
    * A section can run the flowchart itself as a batch job on any scheduler:
      ``type = queue`` with ``scheduler = pbs`` or ``slurm``. ``type = slurm``
      still works.
    * The host where a flowchart runs as a batch job needs this version too:
      older versions do not know ``type = queue``.
    * Output recorded from real SLURM 20.11 and OpenPBS 23.06 sites is replayed
      by the tests.

2026.10.2 -- Initial release: queueing systems for SEAMM
    * Generalizes ``seamm_slurm`` into one module per queueing system behind a
      shared ``Scheduler`` interface: SLURM (``slurm.py``) and PBS
      (``pbs.py``, tested against recorded output only).
    * ``QueueBackend(scheduler, transport)`` with the local and ssh
      transports; the stagers gained ``push``/``pull`` of many directories in
      one ``rsync``.
    * Targets in ``<root>/<jobserver-name>.ini`` gained the optional task keys
      (``tasks``, ``scheduler``, ``shared_filesystem``, ``bundle_tasks``,
      ``bundle_walltime``, ``max_queued_tasks``, ``inline_below``,
      ``remote_python``, ``remote_seamm_root``, ``poll_interval``, ``url``)
      used by ``seamm_exec``'s task layer. Sections without them behave as
      before.
    * SLURM 25.11's ``sacct --json`` exit codes; poll failures reported as
      ``poll_failed`` rather than as jobs that disappeared.
    * A bare SLURM time (``30``) is minutes, as SLURM reads it.
    * ``find_jobs(name)`` finds a user's job by name, queued, running or (from
      accounting) finished, so a submission whose answer was lost can be checked.
