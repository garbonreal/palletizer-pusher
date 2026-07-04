"""Load config file from .toml"""

import os

import toml

import palletizer_pusher.models as models

CONFIG_PATH = "/etc/palletizer_pusher/config.toml"

raw_data = toml.load(CONFIG_PATH)
config: models.Config = models.Config(**raw_data)
