import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

import hummingbot

ADAPTER_DIR = Path(__file__).resolve().parent.parent
LOGS_TEMPLATE = Path(hummingbot.__file__).parent / "templates" / "hummingbot_logs_TEMPLATE.yml"


class LoggingTest(unittest.TestCase):
    def test_warnings_survive_hummingbot_reapplying_its_logging_config(self):
        """The interactive client reapplies its logging config on every `start`, disabling loggers it does not name."""
        with tempfile.TemporaryDirectory() as root:
            Path(root, "logs").mkdir()
            Path(root, "conf").mkdir()
            shutil.copy(LOGS_TEMPLATE, Path(root, "conf", "hummingbot_logs.yml"))
            # In a subprocess, since the config replaces the logging setup of the whole process.
            code = textwrap.dedent(f"""
                import hummingbot
                from hummingbot.client.config.client_config_map import ClientConfigMap
                from hummingbot.client.config.config_helpers import ClientConfigAdapter

                hummingbot.prefix_path = lambda: {root!r}
                config = ClientConfigAdapter(ClientConfigMap())
                hummingbot.init_logging("hummingbot_logs.yml", config)

                from dz_hummingbot import logger as install_logger
                from dz_hummingbot.client import logger
                from dz_hummingbot.data_source import DoubleZeroPerpetualDataSource

                loggers = (install_logger, logger, DoubleZeroPerpetualDataSource.logger())
                hummingbot.init_logging("hummingbot_logs.yml", config)
                for each in loggers:
                    each.warning("still logging")
            """)
            run = subprocess.run([sys.executable, "-c", code], cwd=ADAPTER_DIR, capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stderr)
            log = Path(root, "logs", "logs_hummingbot.log").read_text()
        self.assertEqual(log.count("still logging"), 3, log)
