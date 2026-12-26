// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

#![cfg(unix)]

use crate::support::run;

base_scheduler_conformance::pipe_tests!(run: run);
