import { pathToFileURL } from "node:url";
import { NodeRuntime } from "@effect/platform-node";
import { createServerMainProgram } from "./server-runtime.js";

export const runServerCli = (
  entryUrl: string = import.meta.url,
  argvEntry: string | undefined = process.argv[1],
  runMain: typeof NodeRuntime.runMain = NodeRuntime.runMain,
): boolean => {
  if (argvEntry === undefined || pathToFileURL(argvEntry).href !== entryUrl) {
    return false;
  }

  runMain(createServerMainProgram());

  return true;
};

runServerCli();
