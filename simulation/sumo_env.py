"""SUMO kurulumunu bulur ve ayar dosyasini okur."""
import os
import shutil
import tomllib
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent


def load_config(path=None):
    with open(path or BASE_DIR / "config.toml", "rb") as handle:
        return tomllib.load(handle)


def sumo_home():
    """SUMO_HOME tanimli degilse PATH'teki sumo programindan bulur."""
    home = os.environ.get("SUMO_HOME")
    if not home:
        binary = shutil.which("sumo")
        if not binary:
            raise SystemExit("SUMO bulunamadi: SUMO_HOME tanimlayin veya sumo'yu PATH'e ekleyin.")
        home = str(Path(binary).resolve().parent.parent)
    os.environ["SUMO_HOME"] = home
    return Path(home)


def sumo_binary(name):
    found = shutil.which(name)
    if found:
        return found
    suffix = ".exe" if os.name == "nt" else ""
    return str(sumo_home() / "bin" / (name + suffix))
