ALTER TABLE "run_token" ALTER COLUMN "token_hash_sha256" DROP NOT NULL;--> statement-breakpoint
ALTER TABLE "run_token" ALTER COLUMN "sealed_token" DROP NOT NULL;--> statement-breakpoint
ALTER TABLE "run_token" ADD CONSTRAINT "run_token_secret_whole" CHECK (("run_token"."token_hash_sha256" is null) = ("run_token"."sealed_token" is null));