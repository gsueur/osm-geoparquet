import { defineConfig } from "cf/config";

export default defineConfig({
	worker: {
		name: "nfhl",
		compatibilityDate: "2026-04-01",
		domains: [
			"nfhl.geomermaids.com",
		],
	},
});
