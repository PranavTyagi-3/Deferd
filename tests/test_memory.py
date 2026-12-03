"""Reading the container's memory limit and use from cgroup files."""

from pathlib import Path

from deferd import memory
from deferd.memory import MemoryWatch, container_limit, default_backup_bytes, memory_used
from deferd.testing import FakeClock

MIB = 1024 * 1024


def write(root: Path, name: str, text: str) -> None:
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def test_cgroup_v2(tmp_path: Path) -> None:
    write(tmp_path, "memory.max", "805306368\n")
    write(tmp_path, "memory.current", "1000\n")
    assert container_limit(str(tmp_path)) == 768 * MIB
    assert memory_used(str(tmp_path)) == 1000


def test_cgroup_v2_max_means_no_limit(tmp_path: Path) -> None:
    write(tmp_path, "memory.max", "max\n")
    write(tmp_path, "memory.current", "1000\n")
    assert container_limit(str(tmp_path)) is None
    assert memory_used(str(tmp_path)) == 1000


def test_cgroup_v1(tmp_path: Path) -> None:
    write(tmp_path, "memory/memory.limit_in_bytes", "536870912\n")
    write(tmp_path, "memory/memory.usage_in_bytes", "2000\n")
    assert container_limit(str(tmp_path)) == 512 * MIB
    assert memory_used(str(tmp_path)) == 2000


def test_cgroup_v1_huge_limit_means_no_limit(tmp_path: Path) -> None:
    write(tmp_path, "memory/memory.limit_in_bytes", "9223372036854771712\n")
    write(tmp_path, "memory/memory.usage_in_bytes", "2000\n")
    assert container_limit(str(tmp_path)) is None


def test_v2_wins_over_v1(tmp_path: Path) -> None:
    write(tmp_path, "memory.max", "100\n")
    write(tmp_path, "memory.current", "10\n")
    write(tmp_path, "memory/memory.limit_in_bytes", "200\n")
    write(tmp_path, "memory/memory.usage_in_bytes", "20\n")
    assert (container_limit(str(tmp_path)), memory_used(str(tmp_path))) == (100, 10)


def test_missing_files_and_garbage(tmp_path: Path) -> None:
    assert container_limit(str(tmp_path / "nothing")) is None
    assert memory_used(str(tmp_path / "nothing")) is None
    write(tmp_path, "memory.max", "lots\n")
    assert container_limit(str(tmp_path)) is None


def test_default_backup_bytes() -> None:
    assert default_backup_bytes(None) == 512 * MIB
    assert default_backup_bytes(1000 * MIB) == 400 * MIB


def test_watch_is_high_above_the_high_water_mark(tmp_path: Path) -> None:
    write(tmp_path, "memory.max", "1000\n")
    write(tmp_path, "memory.current", "700\n")
    watch = MemoryWatch(FakeClock(), 0.8, str(tmp_path))
    assert not watch.is_high()
    assert watch.used_share() == 0.7
    clock = FakeClock()
    watch = MemoryWatch(clock, 0.8, str(tmp_path))
    write(tmp_path, "memory.current", "850\n")
    assert watch.is_high()


def test_watch_is_off_without_a_limit(tmp_path: Path) -> None:
    write(tmp_path, "memory.max", "max\n")
    write(tmp_path, "memory.current", "999999\n")
    watch = MemoryWatch(FakeClock(), 0.8, str(tmp_path))
    assert watch.used_share() is None
    assert not watch.is_high()
    assert not MemoryWatch(FakeClock(), 0.8, str(tmp_path / "missing")).is_high()


async def test_watch_reads_the_files_once_a_second(tmp_path: Path, monkeypatch) -> None:
    reads = []

    def fake_used(root: str = memory.CGROUP) -> int:
        reads.append(1)
        return 900

    monkeypatch.setattr(memory, "container_limit", lambda root=memory.CGROUP: 1000)
    monkeypatch.setattr(memory, "memory_used", fake_used)
    clock = FakeClock()
    watch = MemoryWatch(clock, 0.8)
    for _ in range(100):
        assert watch.is_high()
    assert len(reads) == 1
    await clock.advance(seconds=1)
    assert watch.is_high()
    assert len(reads) == 2
