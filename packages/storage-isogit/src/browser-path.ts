import { join, relative, resolve } from "@intx/types/posix-path";

import type { StoragePath } from "./runtime";

export const browserPath: StoragePath = { join, relative, resolve };
