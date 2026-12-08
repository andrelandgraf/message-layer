import { NodeRuntime } from "@effect/platform-node";
import { createServerMainProgram } from "./server-runtime.js";

NodeRuntime.runMain(createServerMainProgram());
