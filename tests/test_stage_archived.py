# -*- coding: utf-8 -*-

"""Copying back a job that archived its loops when it ended.

The "cluster" is another directory here: ssh runs the command locally, and rsync
copies between the two, so the commands and their effect are what is tested.
"""

import os
import shutil
import zipfile

import pytest

from seamm_scheduler.stage import RsyncStager

ZIP = "seamm_iterations.zip"


@pytest.fixture()
def stager(tmp_path):
    if shutil.which("rsync") is None:
        pytest.skip("rsync is not installed")
    ssh = tmp_path / "ssh"
    ssh.write_text('#!/bin/bash\nshift\nexec bash -c "$*"\n')
    rsync = tmp_path / "rsync"
    rsync.write_text(
        "#!/bin/bash\nargs=()\nshift 2\n"
        'for a in "$@"; do args+=("${a#cluster:}"); done\n'
        'exec rsync "${args[@]}"\n'
    )
    for path in (ssh, rsync):
        os.chmod(path, 0o755)
    return RsyncStager("cluster", ssh_command=str(ssh), rsync_command=str(rsync))


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


@pytest.fixture()
def job(tmp_path, stager):
    """A job copied here while its loop ran, half way through iter_2."""
    there, here = tmp_path / "there", tmp_path / "here"
    write(there / "job.out", "running\n")
    write(there / "7" / "iter_1" / "2" / "out.txt", "one\n")
    write(there / "7" / "iter_2" / "2" / "out.txt", "tw")
    write(there / "7" / "iter_3" / "stderr.out", "failed\n")
    write(there / "7" / f"{ZIP}.partial", "half a zip")
    stager.stage_out(there, here)
    assert (here / "7" / "iter_2" / "2" / "out.txt").read_text() == "tw"
    return there, here


def archive(there):
    """What the job does when it ends."""
    write(there / "7" / "iter_2" / "2" / "out.txt", "two\n")
    (there / "7" / f"{ZIP}.partial").unlink()
    with zipfile.ZipFile(there / "7" / ZIP, "w") as zf:
        for name in ("iter_1", "iter_2"):
            path = there / "7" / name
            zf.write(path / "2" / "out.txt", f"{name}/2/out.txt")
            shutil.rmtree(path)


def test_the_older_copies_of_archived_iterations_are_removed(job, stager):
    there, here = job
    archive(there)
    stager.stage_out(there, here)
    names = sorted(p.name for p in (here / "7").iterdir())
    assert names == ["iter_3", ZIP]
    with zipfile.ZipFile(here / "7" / ZIP) as zf:
        assert zf.read("iter_2/2/out.txt") == b"two\n"


def test_files_only_here_are_kept(job, stager):
    there, here = job
    write(here / "7" / "iter_1" / "notes.txt", "mine\n")
    archive(there)
    stager.stage_out(there, here)
    left = [p.relative_to(here / "7" / "iter_1") for p in here.rglob("iter_1/**/*")]
    assert [str(p) for p in left] == ["notes.txt"]
    assert not (here / "7" / "iter_2").exists()


def test_a_folder_the_job_still_has_is_kept(job, stager):
    """The job was copied while it was deleting the folders it had archived."""
    there, here = job
    archive(there)
    write(there / "7" / "iter_2" / "2" / "out.txt", "two\n")
    stager.stage_out(there, here)
    assert not (here / "7" / "iter_1").exists()
    assert (here / "7" / "iter_2" / "2" / "out.txt").read_text() == "two\n"


def test_nothing_is_removed_for_a_zip_the_job_does_not_have(job, stager):
    """An archive made here, or one the job has unpacked again to resume."""
    there, here = job
    with zipfile.ZipFile(here / "7" / ZIP, "w") as zf:
        zf.writestr("iter_1/2/out.txt", "one\n")
    shutil.rmtree(there / "7" / "iter_1")
    stager.stage_out(there, here)
    assert (here / "7" / "iter_1" / "2" / "out.txt").read_text() == "one\n"
