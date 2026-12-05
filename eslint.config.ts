// @ts-check

import * as eslint from "@eslint/js";
import * as tseslint from "typescript-eslint";
import { defineConfig, globalIgnores } from "eslint/config";

const PRODUCTION_IGNORES = [
  "**/*.test.{ts,tsx}",
  "**/*.test-helpers.{ts,tsx}",
  "packages/*/src/testing/**",
  "packages/*/src/internal-fixtures/**",
  "packages/inference-testing/**",
];

const HUB_SESSIONS_BARREL_RESTRICTION = {
  name: "@intx/hub-sessions",
  message:
    "The @intx/hub-sessions barrel loads the hub services and @intx/db. Import from @intx/hub-sessions/substrate.",
};

const WORKFLOW_ROOT_VALUE_RESTRICTION = {
  name: "@intx/workflow",
  message:
    "The @intx/workflow root loads every module of the package. Import a value from a subpath entry, or use a type-only import.",
  allowTypeImports: true,
};

const TESTING_MODULE_MESSAGE =
  "A testing module allows every decision or reads internal state. Import it only from tests and test helpers.";

const STATE_MACHINE_ONLY_MESSAGE =
  "@intx/hub-client ships in the admin UI bundle. Import a workflow value only from @intx/workflow/state-machine, which imports nothing but @intx/types.";

// The import rules check only import and export declarations. These
// selectors apply the same restrictions to a dynamic `import()` and to an
// `import("...")` type. esquery reads a `/` as the end of a regex, so the
// regexes spell it `\x2F`.
const TESTING_MODULE_RE =
  "/^@intx\\x2F[^\\x2F]+\\x2Ftesting(\\x2F|$)|^@intx\\x2Finference-testing(\\x2F|$)|(^|\\x2F)testing(\\x2F[^\\x2F]*)?$/";
const WORKFLOW_NOT_STATE_MACHINE_RE =
  "/^@intx\\x2Fworkflow(\\x2F(?!state-machine$).*)?$/";

function inlineImportSelectors(match: string, message: string) {
  return [
    { selector: `ImportExpression[source.value=${match}]`, message },
    { selector: `TSImportType[argument.literal.value=${match}]`, message },
  ];
}

const USE_PARAMS_SELECTOR = {
  selector:
    "CallExpression[callee.name='useParams'] Property[key.name='strict'][value.value=false]",
  message:
    "Do not use useParams({ strict: false }). Use useParams({ from: '/path/$param' }) for typed route params.",
};

const TESTING_MODULE_SELECTORS = inlineImportSelectors(
  TESTING_MODULE_RE,
  TESTING_MODULE_MESSAGE,
);

const HUB_SESSIONS_BARREL_SELECTORS = inlineImportSelectors(
  "'@intx/hub-sessions'",
  HUB_SESSIONS_BARREL_RESTRICTION.message,
);

// Where a type-only reference is allowed, only a form that loads the module
// is restricted: a dynamic `import()`, and an inline type specifier such as
// `import { type T } from "x"` or `export { type T } from "x"`. Under
// `verbatimModuleSyntax` an inline type specifier still emits
// `import {} from "x"` or `export {} from "x"`. Only `import type` and
// `export type` are erased. `no-import-type-side-effects` refuses the import
// form for every module, not only the restricted one. These selectors refuse
// the dynamic import and the export form of the restricted module.
function valueLoadSelectors(match: string, message: string) {
  return [
    { selector: `ImportExpression[source.value=${match}]`, message },
    {
      selector: `ExportNamedDeclaration[exportKind='value'][source.value=${match}] > ExportSpecifier[exportKind='type']`,
      message,
    },
  ];
}

const WORKFLOW_ROOT_VALUE_SELECTORS = valueLoadSelectors(
  "'@intx/workflow'",
  WORKFLOW_ROOT_VALUE_RESTRICTION.message,
);

const WORKFLOW_NOT_STATE_MACHINE_VALUE_SELECTORS = valueLoadSelectors(
  WORKFLOW_NOT_STATE_MACHINE_RE,
  STATE_MACHINE_ONLY_MESSAGE,
);

export default defineConfig(
  eslint.configs.recommended,
  tseslint.configs.strict,
  tseslint.configs.stylistic,
  globalIgnores(["**/dist/**", "tmp/**"]),
  {
    linterOptions: {
      reportUnusedDisableDirectives: "warn",
    },
    rules: {
      "no-console": "error",
      "@typescript-eslint/no-floating-promises": "error",
      "@typescript-eslint/no-misused-promises": "error",
      "@typescript-eslint/no-unused-expressions": [
        "error",
        { allowTaggedTemplates: true },
      ],
      "@typescript-eslint/consistent-type-definitions": 0,
      "@typescript-eslint/no-unsafe-type-assertion": "error",
      "no-restricted-syntax": ["error", USE_PARAMS_SELECTOR],
      "@typescript-eslint/no-unused-vars": [
        "error",
        {
          args: "all",
          argsIgnorePattern: "^_",
          caughtErrors: "all",
          caughtErrorsIgnorePattern: "^_",
          destructuredArrayIgnorePattern: "^_",
          varsIgnorePattern: "^_",
          ignoreRestSiblings: true,
        },
      ],
    },
    languageOptions: {
      parserOptions: {
        projectService: true,
        tsconfigRootDir: import.meta.dirname,
      },
    },
  },
  {
    files: ["packages/*/src/**/*.{ts,tsx}", "apps/*/src/**/*.{ts,tsx}"],
    ignores: PRODUCTION_IGNORES,
    rules: {
      "no-restricted-imports": [
        "error",
        {
          patterns: [
            {
              group: [
                "@intx/*/testing",
                "@intx/*/testing/*",
                "@intx/inference-testing",
                "@intx/inference-testing/*",
                "**/testing",
                "**/testing/*",
              ],
              message: TESTING_MODULE_MESSAGE,
            },
          ],
        },
      ],
      "no-restricted-syntax": [
        "error",
        USE_PARAMS_SELECTOR,
        ...TESTING_MODULE_SELECTORS,
      ],
    },
  },
  {
    files: ["packages/workflow-host/src/**/*.{ts,tsx}"],
    ignores: [
      ...PRODUCTION_IGNORES,
      "packages/workflow-host/src/supervisor/**",
    ],
    rules: {
      "@typescript-eslint/no-restricted-imports": [
        "error",
        { paths: [HUB_SESSIONS_BARREL_RESTRICTION] },
      ],
      "no-restricted-syntax": [
        "error",
        USE_PARAMS_SELECTOR,
        ...TESTING_MODULE_SELECTORS,
        ...HUB_SESSIONS_BARREL_SELECTORS,
      ],
    },
  },
  {
    files: ["packages/workflow-host/src/supervisor/**/*.{ts,tsx}"],
    ignores: PRODUCTION_IGNORES,
    rules: {
      "@typescript-eslint/no-restricted-imports": [
        "error",
        {
          paths: [
            HUB_SESSIONS_BARREL_RESTRICTION,
            WORKFLOW_ROOT_VALUE_RESTRICTION,
          ],
        },
      ],
      "@typescript-eslint/no-import-type-side-effects": "error",
      "no-restricted-syntax": [
        "error",
        USE_PARAMS_SELECTOR,
        ...TESTING_MODULE_SELECTORS,
        ...HUB_SESSIONS_BARREL_SELECTORS,
        ...WORKFLOW_ROOT_VALUE_SELECTORS,
      ],
    },
  },
  {
    files: ["packages/hub-client/src/**/*.{ts,tsx}"],
    ignores: PRODUCTION_IGNORES,
    rules: {
      "@typescript-eslint/no-restricted-imports": [
        "error",
        {
          patterns: [
            {
              regex: "^@intx/workflow(/(?!state-machine$).*)?$",
              message: STATE_MACHINE_ONLY_MESSAGE,
              allowTypeImports: true,
            },
          ],
        },
      ],
      "@typescript-eslint/no-import-type-side-effects": "error",
      "no-restricted-syntax": [
        "error",
        USE_PARAMS_SELECTOR,
        ...TESTING_MODULE_SELECTORS,
        ...WORKFLOW_NOT_STATE_MACHINE_VALUE_SELECTORS,
      ],
    },
  },
);
