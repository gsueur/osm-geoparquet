import { bindings, defineConfig } from "cf/config";

export default defineConfig({
	worker: {
		name: "geomermaids-s3-api",
		compatibilityDate: "2026-04-01",
		entrypoint: "src/index.js",
		env: {
			BUCKET: bindings.r2({
				name: "parquetry",
			}),
		},
	},
});
