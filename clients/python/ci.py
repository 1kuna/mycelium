"""Run the disposable tuning queue alongside the other client tests in CI."""

import subprocess
import sys
import unittest


class OtherTests(unittest.TestLoader):
    def loadTestsFromModule(self, module, **kwargs):
        if module.__name__ == "test_tuning":
            return self.suiteClass()
        return super().loadTestsFromModule(module, **kwargs)


if __name__ == "__main__":
    tests = OtherTests().discover("tests")
    with subprocess.Popen([sys.executable, "-m", "unittest", "test_tuning"]) as tuning:
        result = unittest.TextTestRunner().run(tests)
    sys.exit(not result.wasSuccessful() or tuning.returncode != 0)
