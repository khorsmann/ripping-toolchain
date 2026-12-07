import importlib.util
import io
import sys
import tempfile
import time
import types
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock


def install_dummy_paho():
    if "paho.mqtt.client" in sys.modules:
        return

    paho_module = types.ModuleType("paho")
    mqtt_module = types.ModuleType("paho.mqtt")
    client_module = types.ModuleType("paho.mqtt.client")

    class DummyClient:
        def __init__(self, **_kwargs):
            pass

        def username_pw_set(self, *_args, **_kwargs):
            pass

        def tls_set(self, *_args, **_kwargs):
            pass

        def connect(self, *_args, **_kwargs):
            pass

        def disconnect(self, *_args, **_kwargs):
            pass

        def publish(self, *_args, **_kwargs):
            pass

    client_module.Client = DummyClient
    client_module.CallbackAPIVersion = types.SimpleNamespace(VERSION2=object())

    paho_module.mqtt = mqtt_module
    mqtt_module.client = client_module

    sys.modules["paho"] = paho_module
    sys.modules["paho.mqtt"] = mqtt_module
    sys.modules["paho.mqtt.client"] = client_module


def load_ripper_module():
    install_dummy_paho()
    ripper_path = Path(__file__).resolve().parents[1] / "ripper" / "ripper.py"
    spec = importlib.util.spec_from_file_location("ripper", ripper_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestRipperVobDir(unittest.TestCase):
    def test_mqtt_publish_waits_for_qos_ack(self):
        ripper = load_ripper_module()
        message = mock.Mock()
        message.is_published.return_value = True
        client = mock.Mock()
        client.publish.return_value = message
        config = {
            "host": "broker",
            "port": 1883,
            "topic": "media/rip/done",
        }

        with mock.patch.object(ripper, "mqtt_client", return_value=client):
            self.assertTrue(ripper.mqtt_publish(config, {"version": 3}))

        client.loop_start.assert_called_once_with()
        message.wait_for_publish.assert_called_once_with(timeout=10)
        client.disconnect.assert_called_once_with()
        client.loop_stop.assert_called_once_with()

    @classmethod
    def setUpClass(cls):
        cls.ripper = load_ripper_module()

    def write_config(self, base: Path) -> Path:
        cfg = base / "ripper.toml"
        cfg.write_text(
            "\n".join(
                [
                    "[mqtt]",
                    'host = "localhost"',
                    "port = 1883",
                    'user = "user"',
                    'password = "pass"',
                    'topic = "media/rip/done"',
                    "ssl = false",
                    "",
                    "[dvd]",
                    'device = "/dev/sr0"',
                    'type = "dvd"',
                    "",
                    "[storage]",
                    f'base_raw = "{base / "raw"}"',
                    'series_path = "Serien"',
                    'movie_path = "Filme"',
                    "",
                    "[heuristics]",
                    "min_episode_minutes = 20",
                    "max_episode_minutes = 60",
                ]
            )
        )
        return cfg

    def test_run_streams_and_returns_output(self):
        terminal = io.StringIO()
        with redirect_stdout(terminal):
            output = self.ripper.run(
                [
                    sys.executable,
                    "-c",
                    "print('erste Zeile'); print('zweite Zeile')",
                ]
            )

        self.assertIn("erste Zeile\nzweite Zeile\n", terminal.getvalue())
        self.assertEqual(output, "erste Zeile\nzweite Zeile\n")

    def test_parse_titles_ignores_localized_messages(self):
        info = """\
MSG:1005,0,1,"MakeMKV gestartet","%1 gestartet","MakeMKV"
MSG:5011,0,0,"Die Aufgabe wurde erfolgreich abgeschlossen","Die Aufgabe wurde erfolgreich abgeschlossen"
TCOUNT:1
TINFO:0,9,0,"1:42:53"
TINFO:0,26,0,"1-13"
SINFO:0,3,1,6203,"Untertitel"
"""

        self.assertEqual(
            self.ripper.parse_titles(info),
            [
                {
                    "title_id": 0,
                    "duration": "1:42:53",
                    "minutes": 102,
                    "chapters": "1-13",
                }
            ],
        )

    def test_complete_info_requires_success_count_and_every_title(self):
        incomplete = """\
MSG:5011,0,0,"Die Aufgabe wurde erfolgreich abgeschlossen"
TCOUNT:2
TINFO:0,9,0,"1:42:53"
"""
        complete = incomplete + 'TINFO:1,9,0,"0:02:21"\n'

        self.assertFalse(self.ripper.makemkv_info_is_complete(incomplete))
        self.assertTrue(self.ripper.makemkv_info_is_complete(complete))

    def test_run_recovers_when_complete_info_process_does_not_exit(self):
        script = """\
import time
print('MSG:5011,0,0,"done"', flush=True)
print('TCOUNT:1', flush=True)
print('TINFO:0,9,0,"1:42:53"', flush=True)
time.sleep(30)
"""
        terminal = io.StringIO()
        started = time.monotonic()
        with redirect_stdout(terminal):
            output = self.ripper.run(
                [sys.executable, "-c", script],
                completion_check=self.ripper.makemkv_info_is_complete,
                completion_idle_timeout=0.05,
            )

        self.assertLess(time.monotonic() - started, 2)
        self.assertTrue(self.ripper.makemkv_info_is_complete(output))
        self.assertIn("festhängenden Prozess", terminal.getvalue())

    def test_rejects_iso_and_vob_dir(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            cfg = self.write_config(base)
            argv = [
                "ripper.py",
                "--movie-name",
                "Movie",
                "--iso",
                "/tmp/disc.iso",
                "--vob-dir",
                "/tmp/VIDEO_TS",
                "--config",
                str(cfg),
            ]
            with mock.patch.object(self.ripper.sys, "argv", argv):
                with self.assertRaises(SystemExit):
                    self.ripper.main()

    def test_vob_dir_requires_vob_files(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            cfg = self.write_config(base)
            vob_dir = base / "VIDEO_TS"
            vob_dir.mkdir()
            argv = [
                "ripper.py",
                "--movie-name",
                "Movie",
                "--vob-dir",
                str(vob_dir),
                "--config",
                str(cfg),
            ]
            with mock.patch.object(self.ripper.sys, "argv", argv):
                with self.assertRaises(SystemExit):
                    self.ripper.main()

    def test_vob_dir_uses_file_target(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            cfg = self.write_config(base)
            vob_dir = base / "VIDEO_TS"
            vob_dir.mkdir()
            (vob_dir / "VTS_01_1.VOB").write_text("data")

            info_text = 'TINFO:0,9,0,"0:42:00"\n'
            recorded = []

            def fake_run(cmd, **_kwargs):
                recorded.append(cmd)
                if cmd[3] == "info":
                    return info_text
                if cmd[3] == "mkv":
                    out_dir = Path(cmd[-1])
                    out_dir.mkdir(parents=True, exist_ok=True)
                    (out_dir / "title_t00.mkv").write_bytes(b"fake")
                return ""

            argv = [
                "ripper.py",
                "--movie-name",
                "Movie",
                "--vob-dir",
                str(vob_dir),
                "--config",
                str(cfg),
            ]

            with mock.patch.object(self.ripper.sys, "argv", argv):
                with mock.patch.object(self.ripper, "run", side_effect=fake_run):
                    with mock.patch.object(
                        self.ripper, "mqtt_test_connection", return_value=False
                    ):
                        with mock.patch.object(self.ripper, "mqtt_publish"):
                            with mock.patch.object(self.ripper.time, "sleep"):
                                self.ripper.main()

            self.assertTrue(recorded)
            self.assertEqual(recorded[0][4], f"file:{vob_dir}")
            movie_out = base / "raw" / "dvd" / "Filme" / "Movie.mkv"
            self.assertTrue(movie_out.exists())

    def test_iso_uses_iso_target(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            cfg = self.write_config(base)
            iso_path = base / "movie.iso"
            iso_path.write_bytes(b"fake iso")
            recorded = []

            def fake_run(cmd, **_kwargs):
                recorded.append(cmd)
                if cmd[3] == "info":
                    return 'TINFO:0,9,0,"0:42:00"\n'
                if cmd[3] == "mkv":
                    out_dir = Path(cmd[-1])
                    out_dir.mkdir(parents=True, exist_ok=True)
                    (out_dir / "title_t00.mkv").write_bytes(b"fake")
                return ""

            argv = [
                "ripper.py",
                "--movie-name",
                "Movie",
                "--iso",
                str(iso_path),
                "--config",
                str(cfg),
            ]

            with mock.patch.object(self.ripper.sys, "argv", argv):
                with mock.patch.object(self.ripper, "run", side_effect=fake_run):
                    with mock.patch.object(
                        self.ripper, "mqtt_test_connection", return_value=False
                    ):
                        with mock.patch.object(self.ripper, "mqtt_publish"):
                            with mock.patch.object(self.ripper.time, "sleep"):
                                self.ripper.main()

            self.assertEqual(recorded[0][4], f"iso:{iso_path}")
            self.assertEqual(recorded[1][4], f"iso:{iso_path}")
            self.assertTrue((base / "raw" / "dvd" / "Filme" / "Movie.mkv").exists())

    def test_interlaced_flag_sets_payload(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            cfg = self.write_config(base)
            vob_dir = base / "VIDEO_TS"
            vob_dir.mkdir()
            (vob_dir / "VTS_01_1.VOB").write_text("data")

            info_text = 'TINFO:0,9,0,"0:42:00"\n'
            payloads = []

            def fake_run(cmd, **_kwargs):
                if cmd[3] == "info":
                    return info_text
                if cmd[3] == "mkv":
                    out_dir = Path(cmd[-1])
                    out_dir.mkdir(parents=True, exist_ok=True)
                    (out_dir / "title_t00.mkv").write_bytes(b"fake")
                return ""

            def fake_publish(_config, payload):
                payloads.append(payload)

            argv = [
                "ripper.py",
                "--movie-name",
                "Movie",
                "--vob-dir",
                str(vob_dir),
                "--config",
                str(cfg),
                "--interlaced",
            ]

            with mock.patch.object(self.ripper.sys, "argv", argv):
                with mock.patch.object(self.ripper, "run", side_effect=fake_run):
                    with mock.patch.object(
                        self.ripper, "mqtt_test_connection", return_value=False
                    ):
                        with mock.patch.object(
                            self.ripper, "mqtt_publish", side_effect=fake_publish
                        ):
                            with mock.patch.object(self.ripper.time, "sleep"):
                                self.ripper.main()

            self.assertEqual(len(payloads), 1)
            self.assertIs(payloads[0]["interlaced"], True)

    def test_series_rips_each_title_in_isolated_temp_dir(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            cfg = self.write_config(base)
            vob_dir = base / "VIDEO_TS"
            vob_dir.mkdir()
            (vob_dir / "VTS_01_1.VOB").write_text("data")

            outdir = base / "raw" / "dvd" / "Serien" / "Show" / "S01" / "disc01"
            outdir.mkdir(parents=True)
            stale = outdir / "stale-newest.mkv"
            stale.write_bytes(b"stale")

            info_text = "\n".join(
                [
                    'TINFO:7,9,0,"0:42:00"',
                    'TINFO:3,9,0,"0:41:00"',
                ]
            )
            ripped_titles = []
            mkv_outdirs = []

            def fake_run(cmd, **_kwargs):
                if cmd[3] == "info":
                    return info_text
                if cmd[3] == "mkv":
                    tid = int(cmd[5])
                    out_dir = Path(cmd[-1])
                    mkv_outdirs.append(out_dir)
                    out_dir.mkdir(parents=True, exist_ok=True)
                    (out_dir / f"title_{tid}.mkv").write_bytes(f"title-{tid}".encode())
                    ripped_titles.append(tid)
                return ""

            argv = [
                "ripper.py",
                "--series",
                "Show",
                "--season",
                "01",
                "--disc",
                "disc01",
                "--episode-start",
                "5",
                "--vob-dir",
                str(vob_dir),
                "--config",
                str(cfg),
            ]

            with mock.patch.object(self.ripper.sys, "argv", argv):
                with mock.patch.object(self.ripper, "run", side_effect=fake_run):
                    with mock.patch.object(
                        self.ripper, "mqtt_test_connection", return_value=False
                    ):
                        with mock.patch.object(self.ripper, "mqtt_publish"):
                            with mock.patch.object(self.ripper.time, "sleep"):
                                self.ripper.main()

            self.assertEqual(ripped_titles, [3, 7])
            self.assertEqual(
                (outdir / "Show-S01E05.mkv").read_bytes(),
                b"title-3",
            )
            self.assertEqual(
                (outdir / "Show-S01E06.mkv").read_bytes(),
                b"title-7",
            )
            self.assertEqual(stale.read_bytes(), b"stale")
            self.assertTrue(mkv_outdirs)
            for mkv_outdir in mkv_outdirs:
                self.assertNotEqual(mkv_outdir, outdir)
                self.assertEqual(mkv_outdir.parent.parent, outdir)
            self.assertFalse(list(outdir.glob("*.tmp*")))

    def test_series_resume_skips_existing_episodes_and_keeps_title_mapping(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            cfg = self.write_config(base)
            vob_dir = base / "VIDEO_TS"
            vob_dir.mkdir()
            (vob_dir / "VTS_01_1.VOB").write_text("data")

            outdir = base / "raw" / "dvd" / "Serien" / "DEFIANCE" / "S03" / "03"
            outdir.mkdir(parents=True)
            (outdir / "DEFIANCE-S03E07.mkv").write_bytes(b"existing-7")
            (outdir / "DEFIANCE-S03E08.mkv").write_bytes(b"existing-8")

            info_text = "\n".join(
                [
                    'TINFO:0,9,0,"0:42:00"',
                    'TINFO:1,9,0,"0:42:00"',
                    'TINFO:2,9,0,"0:42:00"',
                ]
            )
            ripped_titles = []
            payloads = []

            def fake_run(cmd, **_kwargs):
                if cmd[3] == "info":
                    return info_text
                if cmd[3] == "mkv":
                    tid = int(cmd[5])
                    out_dir = Path(cmd[-1])
                    out_dir.mkdir(parents=True, exist_ok=True)
                    (out_dir / f"title_{tid}.mkv").write_bytes(f"title-{tid}".encode())
                    ripped_titles.append(tid)
                return ""

            def fake_publish(_config, payload):
                payloads.append(payload)

            argv = [
                "ripper.py",
                "--series",
                "DEFIANCE",
                "--season",
                "03",
                "--disc",
                "03",
                "--episode-start",
                "7",
                "--vob-dir",
                str(vob_dir),
                "--config",
                str(cfg),
            ]

            with mock.patch.object(self.ripper.sys, "argv", argv):
                with mock.patch.object(self.ripper, "run", side_effect=fake_run):
                    with mock.patch.object(
                        self.ripper, "mqtt_test_connection", return_value=False
                    ):
                        with mock.patch.object(
                            self.ripper, "mqtt_publish", side_effect=fake_publish
                        ):
                            with mock.patch.object(self.ripper.time, "sleep"):
                                self.ripper.main()

            self.assertEqual(ripped_titles, [2])
            self.assertEqual(
                (outdir / "DEFIANCE-S03E07.mkv").read_bytes(), b"existing-7"
            )
            self.assertEqual(
                (outdir / "DEFIANCE-S03E08.mkv").read_bytes(), b"existing-8"
            )
            self.assertEqual((outdir / "DEFIANCE-S03E09.mkv").read_bytes(), b"title-2")
            self.assertEqual(len(payloads), 1)
            self.assertEqual(
                [Path(item).name for item in payloads[0]["files"]],
                [
                    "DEFIANCE-S03E07.mkv",
                    "DEFIANCE-S03E08.mkv",
                    "DEFIANCE-S03E09.mkv",
                ],
            )

    def test_single_created_mkv_rejects_ambiguous_temp_output(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            (base / "a.mkv").write_bytes(b"a")
            (base / "b.mkv").write_bytes(b"b")

            with self.assertRaisesRegex(RuntimeError, "mehrere MKV-Dateien"):
                self.ripper.single_created_mkv(base)


if __name__ == "__main__":
    unittest.main()
