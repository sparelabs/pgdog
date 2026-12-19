#!/bin/bash
set -e
SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
pushd ${SCRIPT_DIR}
if ! bundle check >/dev/null 2>&1; then
    bundle config set --local path vendor/bundle
    bundle install
fi
bundle exec rspec *_spec.rb
popd
