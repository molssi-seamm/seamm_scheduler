# -*- coding: utf-8 -*-

"""Stage a job's working directory to/from a remote host.

Needed when a JobServer's ``transport = ssh`` points at a host that shares
no filesystem with the JobServer itself -- unlike every case validated so
far, where the JobServer runs on (or already shares storage with) the
SLURM submit host. Paired with the transport the same way
``LocalSlurm``/``SshSlurm`` are: ``LocalStager`` for the shared-storage
case (a no-op) and ``RsyncStager`` for the no-shared-filesystem case.

Lives here, not in ``seamm_jobserver``, for the same reason ``config.py``
does: a lightweight consumer should be able to use the transport without
pulling in the rest of ``seamm_jobserver`` (psutil, GUI code, job-running
machinery). See ``seamm_jobserver``'s ``docs/developer_guide/campaigns/
2026-08-05/`` (Phase 8) for the full design this implements.

The task layer (``seamm_exec``'s scheduler back end) moves many small task
directories at once: :meth:`JobStager.push` and :meth:`JobStager.pull` copy a
list of paths relative to a base directory in one ``rsync``.
"""

from pathlib import Path, PurePosixPath
import shlex
import subprocess
import zipfile
from abc import ABC, abstractmethod

# Shared filename (not a full path -- callers join it under a job's own
# local working directory) for an advisory lock guarding concurrent
# stage_out() calls for the same job -- e.g. seamm_jobserver's real
# end-of-run pull racing a Dashboard's on-demand "sync a still-running
# job's files now" pull. Lives here (a plain string constant, no new
# dependency) rather than as locking logic in this module, since
# seamm_scheduler is deliberately dependency-free (see pyproject.toml) --
# each consumer already depends on `fasteners` for its own reasons and
# uses this filename to agree on where to acquire an
# InterProcessLock, without seamm_scheduler itself needing to depend on it.
STAGE_LOCK_FILENAME = ".stage.lock"


class StageError(RuntimeError):
    """Raised when staging a job's files to or from a remote host fails."""


class JobStager(ABC):
    """Moves a job's working directory to/from wherever it actually needs
    to run."""

    @abstractmethod
    def stage_in(self, local_wdir, remote_wdir):
        """Make ``remote_wdir`` ready to run the job, from ``local_wdir``.

        Returns the working directory the job should actually use (for the
        ``#SBATCH --chdir`` directive, and for the job's own command line)
        -- ``local_wdir`` itself for ``LocalStager``, ``remote_wdir`` for
        ``RsyncStager``.
        """

    @abstractmethod
    def stage_out(self, remote_wdir, local_wdir):
        """Pull a finished job's files back, so ``job_data.json`` and the
        flowchart's results land in ``local_wdir`` where the JobServer
        (and the dashboard) can see them. No-op for ``LocalStager``."""

    def remote_exists(self, remote_wdir):
        """Whether ``remote_wdir`` already exists where the job runs: a job that is
        resumed or resubmitted there then needs nothing staged in. Always True for
        ``LocalStager``, which uses the local directory itself."""
        return True

    def missing_here(self, remote_wdir, local_wdir, ignore=()):
        """The files in ``remote_wdir`` that are not the same in ``local_wdir``.

        A file counts as copied back when ``local_wdir`` has it at the same
        relative path, with the same size or a newer modification time (the
        JobServer rewrites some files, such as ``job_data.json``, after copying
        them back). Files matching a pattern in ``ignore`` (``fnmatch``, against
        the relative path or the file's name) are not checked: those a hook
        consumes here after the copy back, such as the Thermochemistry step's
        ``harvest_fragments.json``. Returns a list of ``(relative path,
        reason)``; empty when every remote file is here. Always empty for
        ``LocalStager``.
        """
        return []

    def remove_remote(self, remote_wdir, local_wdir, ignore=()):
        """Remove a finished job's ``remote_wdir``, after checking with
        :meth:`missing_here` that its files are all in ``local_wdir``.

        ``ignore`` is passed to :meth:`missing_here`. Returns True if the
        directory was removed, False if there was nothing to remove
        (``LocalStager``, whose remote directory is the local one). Raises
        :class:`StageError`, removing nothing, if any file is missing here or the
        check fails.
        """
        return False

    def push(self, local_base, remote_base, paths, *, delete=False):
        """Copy ``paths`` (relative to ``local_base``) to the same places under
        ``remote_base``. No-op for ``LocalStager``."""

    def pull(self, remote_base, local_base, paths, *, exclude=()):
        """Copy ``paths`` (relative to ``remote_base``) back under
        ``local_base``. No-op for ``LocalStager``."""


class LocalStager(JobStager):
    """No-op: the JobServer already shares storage with the SLURM submit
    host (every case validated so far), so there's nothing to move."""

    def stage_in(self, local_wdir, remote_wdir):
        return local_wdir

    def stage_out(self, remote_wdir, local_wdir):
        pass


# Files that must match the other side exactly, deleted when it no longer has
# them: SQLite's side files (the write-ahead log, its index and the rollback
# journal) and a parallel loop's ``loop_entry.db``. Copying never deletes, and a
# stale log left beside a newer database (the job finished and folded its log in
# after an earlier copy brought the log here) is replayed over that database when
# it is opened: the job database then looks as it was at the earlier copy. A
# ``loop_entry.db`` staged back while its loop ran would stay for good, as would a
# ``seamm_iterations.zip.partial`` staged back while a job archived its loops.
#
# This is done by listing the files, not with rsync's filters: an rsync filter
# that deletes only these files and never a directory ("P */") behaves
# differently in openrsync (macOS), which then protects the directories'
# contents too, so nested files were not removed.
MIRRORED_NAMES = (
    "*-wal",
    "*-shm",
    "*-journal",
    "loop_entry.db",
    "seamm_iterations.zip.partial",
)

# The zip a job packs a loop's iteration folders into when it ends
# (seamm_util.job_archive)
ARCHIVE_NAME = "seamm_iterations.zip"


def _mirrored(name):
    import fnmatch

    return any(fnmatch.fnmatch(name, pattern) for pattern in MIRRORED_NAMES)


def _local_mirrored(directory):
    """The mirrored files under a local directory, as relative paths."""
    base = Path(directory)
    if not base.is_dir():
        return []
    return sorted(
        str(p.relative_to(base))
        for p in base.rglob("*")
        if p.is_file() and _mirrored(p.name)
    )


def _archived_folders(directory):
    """The folders under a local directory that are also in the zip beside them, as
    ``{relative path of the zip: [folder name]}``."""
    result = {}
    base = Path(directory)
    if not base.is_dir():
        return result
    for path in base.rglob(ARCHIVE_NAME):
        try:
            with zipfile.ZipFile(path) as zf:
                names = {name.split("/", 1)[0] for name in zf.namelist()}
        except zipfile.BadZipFile:
            continue
        folders = sorted(n for n in names if n and (path.parent / n).is_dir())
        if folders:
            result[str(path.relative_to(base))] = folders
    return result


def _remove_archived(zip_path, folders):
    """Remove from ``folders``, beside the zip, the files that the zip has. Anything
    else in them stays."""
    parent = zip_path.parent
    wanted = set(folders)
    directories = {parent / name for name in folders}
    with zipfile.ZipFile(zip_path) as zf:
        members = [n for n in zf.namelist() if n.split("/", 1)[0] in wanted]
    for name in members:
        if name.startswith("/") or ".." in name.split("/"):
            continue
        path = parent / name
        if name.endswith("/"):
            directories.add(path)
            continue
        if path.is_file() or path.is_symlink():
            path.unlink()
        for above in path.parents:
            if above == parent:
                break
            directories.add(above)
    for path in sorted(directories, key=lambda p: -len(p.parts)):
        try:
            path.rmdir()
        except OSError:
            pass  # not empty, or already gone


class RsyncStager(JobStager):
    """Pushes/pulls a job's working directory to/from a remote host with no
    shared filesystem, over ``rsync -e ssh``. Assumes the same
    passwordless SSH access ``SshSlurm`` does.

    A job's working directory is already self-contained by the time a
    JobServer picks it up: ``flowchart.flow``, the ``job_data.json`` stub,
    and a ``data/`` directory holding every file the flowchart references
    -- SEAMM's existing ``type: "file"`` control-parameter mechanism
    (``seamm_dashboard_client.dashboard.Dashboard.submit()`` +
    ``safe_filename()``) already stages those into ``data/`` and rewrites
    the command line to ``job:data/...`` at submission time, before this
    ever runs. So staging is just "copy the whole directory," not a
    general arbitrary-path resolver.

    Known limitation, not handled here: a ``job://<n>/...`` cross-job file
    reference (e.g. a restart checkpoint from another job) points outside
    the referencing job's own working directory, so it isn't staged --
    such a reference in a job routed through this stager will fail to
    resolve on the remote host.
    """

    def __init__(
        self,
        host,
        *,
        ssh_command="ssh",
        rsync_command="rsync",
        ssh_options=(),
        timeout=None,
    ):
        self.host = host
        self.ssh_command = ssh_command
        self.rsync_command = rsync_command
        self.ssh_options = list(ssh_options)
        self.timeout = timeout

    def stage_in(self, local_wdir, remote_wdir):
        self._run_ssh(["mkdir", "-p", str(remote_wdir)])
        self._rsync(f"{local_wdir}/", f"{self.host}:{remote_wdir}/")
        # Remove there the mirrored files no longer here
        names = " -o ".join(f"-name {shlex.quote(n)}" for n in MIRRORED_NAMES)
        found = self._ssh_output(
            f"cd {shlex.quote(str(remote_wdir))} && find . -type f \\( {names} \\)"
        )
        local = Path(local_wdir)
        stale = [
            f
            for f in (line.strip() for line in found.splitlines())
            if f and not (local / f).exists()
        ]
        if stale:
            self._ssh_output(
                f"cd {shlex.quote(str(remote_wdir))} && "
                'while IFS= read -r f; do rm -f -- "$f"; done',
                input_text="\n".join(stale) + "\n",
            )
        return remote_wdir

    def remote_exists(self, remote_wdir):
        found = self._ssh_output(
            f"test -d {shlex.quote(str(remote_wdir))} && echo yes || true"
        )
        return found.strip() == "yes"

    def missing_here(self, remote_wdir, local_wdir, ignore=()):
        import fnmatch

        listing = self._ssh_output(
            f"cd {shlex.quote(str(remote_wdir))} && "
            "find . -mindepth 1 \\( -type f -o -type l \\) "
            "-printf '%P\\t%s\\t%T@\\t%y\\n'"
        )
        local = Path(local_wdir)
        missing = []
        for line in listing.splitlines():
            if not line.strip():
                continue
            try:
                name, size, mtime, kind = line.rsplit("\t", 3)
                size, mtime = int(size), float(mtime)
            except ValueError:
                missing.append((line, "could not read the remote listing"))
                continue
            if any(
                fnmatch.fnmatch(name, pattern)
                or fnmatch.fnmatch(name.rsplit("/", 1)[-1], pattern)
                for pattern in ignore
            ):
                continue
            path = local / name
            if kind == "l":
                if not path.is_symlink() and not path.exists():
                    missing.append((name, "the link is not here"))
                continue
            try:
                info = path.lstat()
            except FileNotFoundError:
                missing.append((name, "not here"))
                continue
            if info.st_size != size and info.st_mtime <= mtime:
                missing.append(
                    (name, f"{info.st_size} bytes here, {size} there, and not newer")
                )
        return missing

    def remove_remote(self, remote_wdir, local_wdir, ignore=()):
        remote = PurePosixPath(str(remote_wdir))
        # Never anything but a job's own directory: absolute, and not a top level
        if not remote.is_absolute() or len(remote.parts) < 4 or ".." in remote.parts:
            raise StageError(f"refusing to remove {remote_wdir} on {self.host}")
        if not self.remote_exists(remote_wdir):
            return False
        missing = self.missing_here(remote_wdir, local_wdir, ignore=ignore)
        if missing:
            examples = "; ".join(f"{name}: {why}" for name, why in missing[:5])
            raise StageError(
                f"{len(missing)} file(s) of {self.host}:{remote_wdir} are not the "
                f"same in {local_wdir}, so it was kept: {examples}"
            )
        self._run_ssh(["rm", "-rf", "--", str(remote)])
        return True

    def stage_out(self, remote_wdir, local_wdir):
        self._rsync(f"{self.host}:{remote_wdir}/", f"{local_wdir}/")
        # Remove here the mirrored files no longer there
        candidates = _local_mirrored(local_wdir)
        if candidates:
            there = self._ssh_output(
                f"cd {shlex.quote(str(remote_wdir))} && "
                'while IFS= read -r f; do [ -e "$f" ] && printf "%s\\n" "$f"; done; '
                "true",
                input_text="\n".join(candidates) + "\n",
            )
            present = {line.strip() for line in there.splitlines()}
            for name in candidates:
                if name not in present:
                    (Path(local_wdir) / name).unlink(missing_ok=True)
        self._drop_archived(remote_wdir, local_wdir)

    def _drop_archived(self, remote_wdir, local_wdir):
        """Remove the copies here of iteration folders the job has since archived.

        A job that archives its loops replaces their iteration folders by a zip.
        Folders copied here while it ran stay, since copying never deletes, and
        readers take a real file before an archived one: they would show the files as
        they were then, perhaps half written. A folder goes only if the job there has
        the zip and no longer has the folder, and only its files that are in the zip.
        """
        archived = _archived_folders(local_wdir)
        if not archived:
            return
        lines = []
        for name, folders in archived.items():
            lines.append(name)
            lines.extend((PurePosixPath(name).parent / f).as_posix() for f in folders)
        there = self._ssh_output(
            f"cd {shlex.quote(str(remote_wdir))} && "
            'while IFS= read -r f; do [ -e "$f" ] && printf "%s\\n" "$f"; done; '
            "true",
            input_text="\n".join(lines) + "\n",
        )
        present = {line.strip() for line in there.splitlines()}
        for name, folders in archived.items():
            if name not in present:
                continue
            gone = [
                f
                for f in folders
                if (PurePosixPath(name).parent / f).as_posix() not in present
            ]
            if gone:
                _remove_archived(Path(local_wdir) / name, gone)

    def push(self, local_base, remote_base, paths, *, delete=False):
        """One ``rsync --files-from`` for many paths: a bundle's task
        directories, say, rather than one ssh connection each."""
        paths = [str(p) for p in paths]
        if not paths:
            return
        self._run_ssh(["mkdir", "-p", str(remote_base)])
        extra = ["--delete"] if delete else []
        self._rsync(
            f"{local_base}/",
            f"{self.host}:{remote_base}/",
            extra=["-r", "--files-from=-"] + extra,
            input_text="\n".join(paths) + "\n",
        )

    def pull(self, remote_base, local_base, paths, *, exclude=()):
        paths = [str(p) for p in paths]
        if not paths:
            return
        extra = ["-r", "--files-from=-"]
        for pattern in exclude:
            extra += ["--exclude", pattern]
        self._rsync(
            f"{self.host}:{remote_base}/",
            f"{local_base}/",
            extra=extra,
            input_text="\n".join(paths) + "\n",
        )

    def _run_ssh(self, argv):
        remote_cmd = " ".join(shlex.quote(a) for a in argv)
        kwargs = {} if self.timeout is None else {"timeout": self.timeout}
        try:
            proc = subprocess.run(
                [self.ssh_command, *self.ssh_options, self.host, remote_cmd],
                capture_output=True,
                text=True,
                **kwargs,
            )
        except subprocess.TimeoutExpired:
            raise StageError(
                f"ssh: {self.host} {remote_cmd!r} timed out after {self.timeout} s"
            ) from None
        if proc.returncode != 0:
            raise StageError(
                f"{self.ssh_command} {self.host} {remote_cmd!r} failed "
                f"({proc.returncode}): {proc.stderr.strip()}"
            )

    def _ssh_output(self, remote_cmd, input_text=None):
        """Run a shell command on the host; its standard output."""
        kwargs = {} if self.timeout is None else {"timeout": self.timeout}
        try:
            proc = subprocess.run(
                [self.ssh_command, *self.ssh_options, self.host, remote_cmd],
                input=input_text,
                capture_output=True,
                text=True,
                **kwargs,
            )
        except subprocess.TimeoutExpired:
            raise StageError(
                f"ssh: {self.host} {remote_cmd!r} timed out after {self.timeout} s"
            ) from None
        if proc.returncode != 0:
            raise StageError(
                f"{self.ssh_command} {self.host} {remote_cmd!r} failed "
                f"({proc.returncode}): {proc.stderr.strip()}"
            )
        return proc.stdout

    def _rsync(self, src, dst, *, extra=(), input_text=None):
        ssh = self.ssh_command
        if self.ssh_options:
            ssh = " ".join(shlex.quote(a) for a in [ssh, *self.ssh_options])
        argv = [self.rsync_command, "-e", ssh, "-a", *extra, src, dst]
        kwargs = {} if self.timeout is None else {"timeout": self.timeout}
        try:
            if input_text is None:
                proc = subprocess.run(argv, capture_output=True, text=True, **kwargs)
            else:
                proc = subprocess.run(
                    argv, input=input_text, capture_output=True, text=True, **kwargs
                )
        except subprocess.TimeoutExpired:
            raise StageError(
                f"ssh: rsync {src} -> {dst} timed out after {self.timeout} s"
            ) from None
        if proc.returncode != 0:
            raise StageError(
                f"rsync {src} -> {dst} failed ({proc.returncode}): "
                f"{proc.stderr.strip()}"
            )
