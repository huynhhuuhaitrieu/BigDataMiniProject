"""Find Java 17 for Spark 3.5.1 child processes (macOS, Linux and WSL).

Shared by webui/server.py and assess/run_assessment.py so both look in the same places.
"""
import os
from pathlib import Path
import subprocess


def java17_home():
    """Return a Java 17 home directory, or None. Spark 3.5.1 fails on newer JDKs."""
    current = os.environ.get('JAVA_HOME', '')
    if '17' in current:
        return current
    try:
        # macOS: java_home may silently fall back to a newer JDK, so check the result.
        found = subprocess.run(['/usr/libexec/java_home', '-v', '17'], capture_output=True, text=True, timeout=5)
        if found.returncode == 0 and '17' in Path(found.stdout.strip()).name:
            return found.stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        pass
    for prefix in ('/opt/homebrew/opt/openjdk@17', '/usr/local/opt/openjdk@17'):
        home = Path(prefix) / 'libexec/openjdk.jdk/Contents/Home'
        if home.is_dir():
            return str(home)
    jvm = Path('/usr/lib/jvm')  # Debian/Ubuntu, including WSL: apt install openjdk-17-jdk
    found = sorted(jvm.glob('*17*')) if jvm.is_dir() else []
    return str(found[0]) if found else None


def spark_env(python):
    """Environment for a child process that starts PySpark with this Python and Java 17."""
    env = dict(os.environ, PYSPARK_PYTHON=python, PYTHONUNBUFFERED='1')
    home = java17_home()
    if home:
        env['JAVA_HOME'] = home
        env['PATH'] = str(Path(home) / 'bin') + os.pathsep + env.get('PATH', '')
    return env
