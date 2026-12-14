#!/bin/env bash

DOCKER_BUILDKIT=1 docker build --network=host --output=. .
./nfcapd2rowbin --help
