using System;
using Microsoft.EntityFrameworkCore.Migrations;
using Npgsql.EntityFrameworkCore.PostgreSQL.Metadata;

#nullable disable

#pragma warning disable CA1814 // Prefer jagged arrays over multidimensional

namespace BulkDataPipeline.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class Initial : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateTable(
                name: "imports",
                columns: table => new
                {
                    id = table.Column<Guid>(type: "uuid", nullable: false),
                    file_name = table.Column<string>(type: "text", nullable: false),
                    file_size_bytes = table.Column<long>(type: "bigint", nullable: false),
                    storage_key = table.Column<string>(type: "text", nullable: false),
                    status = table.Column<string>(type: "text", nullable: false),
                    uploaded_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: false, defaultValueSql: "clock_timestamp()"),
                    started_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                    finished_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                    total_records = table.Column<int>(type: "integer", nullable: true),
                    processed_records = table.Column<int>(type: "integer", nullable: false),
                    successful_records = table.Column<int>(type: "integer", nullable: false),
                    invalid_records = table.Column<int>(type: "integer", nullable: false),
                    duplicate_records = table.Column<int>(type: "integer", nullable: false),
                    failure_code = table.Column<string>(type: "text", nullable: true),
                    failure_line_number = table.Column<int>(type: "integer", nullable: true),
                    active_attempt = table.Column<int>(type: "integer", nullable: false),
                    last_record_number = table.Column<int>(type: "integer", nullable: false),
                    resume_state = table.Column<string>(type: "jsonb", nullable: true),
                    next_attempt_at = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                    version = table.Column<long>(type: "bigint", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_imports", x => x.id);
                    table.CheckConstraint("balance", "processed_records BETWEEN 0 AND 1000000 AND processed_records = successful_records + invalid_records + duplicate_records AND least(successful_records,invalid_records,duplicate_records)>=0 AND last_record_number=processed_records+1 AND (total_records IS NULL OR total_records=processed_records)");
                    table.CheckConstraint("source_file", "storage_key=id::text || '.csv' AND file_size_bytes BETWEEN 1 AND 536870912");
                    table.CheckConstraint("workflow", "status IN ('pending','processing','failed','completed','partially_completed') AND (status='failed')=(failure_code IS NOT NULL) AND (finished_at IS NULL)=(status IN ('pending','processing')) AND (started_at IS NULL)=(active_attempt=0) AND active_attempt BETWEEN 0 AND 3 AND (status <> 'completed' OR (successful_records=processed_records AND processed_records>0)) AND (status <> 'partially_completed' OR (successful_records>0 AND successful_records<processed_records))");
                });

            migrationBuilder.CreateTable(
                name: "customers",
                columns: table => new
                {
                    id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                    import_id = table.Column<Guid>(type: "uuid", nullable: false),
                    customer_id = table.Column<string>(type: "text", nullable: false),
                    first_name = table.Column<string>(type: "text", nullable: false),
                    last_name = table.Column<string>(type: "text", nullable: false),
                    national_id = table.Column<string>(type: "text", nullable: false),
                    email = table.Column<string>(type: "text", nullable: false),
                    phone = table.Column<string>(type: "text", nullable: false),
                    birth_date = table.Column<DateOnly>(type: "date", nullable: false),
                    created_date = table.Column<DateOnly>(type: "date", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_customers", x => x.id);
                    table.CheckConstraint("customer_format", "national_id ~ '^[1-9][0-9]{10}$' AND phone ~ '^[+][0-9]{8,15}$' AND birth_date<=created_date AND birth_date>=DATE '0001-01-01' AND created_date<=DATE '9999-12-31' AND length(email)<=254 AND first_name<>'' AND last_name<>'' AND customer_id<>''");
                    table.ForeignKey(
                        name: "FK_customers_imports_import_id",
                        column: x => x.import_id,
                        principalTable: "imports",
                        principalColumn: "id",
                        onDelete: ReferentialAction.Restrict);
                });

            migrationBuilder.CreateTable(
                name: "import_errors",
                columns: table => new
                {
                    import_id = table.Column<Guid>(type: "uuid", nullable: false),
                    record_number = table.Column<int>(type: "integer", nullable: false),
                    line_number = table.Column<int>(type: "integer", nullable: false),
                    category = table.Column<string>(type: "text", nullable: false),
                    reason_codes = table.Column<string[]>(type: "text[]", nullable: false),
                    rejected_record = table.Column<string>(type: "jsonb", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_import_errors", x => new { x.import_id, x.record_number });
                    table.CheckConstraint("error_shape", "category IN ('invalid','duplicate') AND cardinality(reason_codes)>0 AND record_number BETWEEN 2 AND 1000001 AND line_number>=record_number");
                    table.ForeignKey(
                        name: "FK_import_errors_imports_import_id",
                        column: x => x.import_id,
                        principalTable: "imports",
                        principalColumn: "id",
                        onDelete: ReferentialAction.Restrict);
                });

            migrationBuilder.CreateTable(
                name: "worker_slots",
                columns: table => new
                {
                    id = table.Column<int>(type: "integer", nullable: false),
                    import_id = table.Column<Guid>(type: "uuid", nullable: true),
                    token = table.Column<Guid>(type: "uuid", nullable: true),
                    expires = table.Column<DateTime>(type: "timestamp with time zone", nullable: true),
                    version = table.Column<long>(type: "bigint", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_worker_slots", x => x.id);
                    table.CheckConstraint("valid_slot", "id IN (1,2) AND (import_id IS NULL)=(token IS NULL) AND (expires IS NULL)=(token IS NULL)");
                    table.ForeignKey(
                        name: "FK_worker_slots_imports_import_id",
                        column: x => x.import_id,
                        principalTable: "imports",
                        principalColumn: "id",
                        onDelete: ReferentialAction.Restrict);
                });

            migrationBuilder.InsertData(
                table: "worker_slots",
                columns: new[] { "id", "expires", "import_id", "token", "version" },
                values: new object[,]
                {
                    { 1, null, null, null, 0L },
                    { 2, null, null, null, 0L }
                });

            migrationBuilder.CreateIndex(
                name: "IX_customers_import_id",
                table: "customers",
                column: "import_id");

            migrationBuilder.CreateIndex(
                name: "IX_customers_national_id",
                table: "customers",
                column: "national_id",
                unique: true);

            migrationBuilder.CreateIndex(
                name: "IX_imports_status_next_attempt_at",
                table: "imports",
                columns: new[] { "status", "next_attempt_at" });

            migrationBuilder.CreateIndex(
                name: "IX_imports_uploaded_at_id",
                table: "imports",
                columns: new[] { "uploaded_at", "id" });

            migrationBuilder.CreateIndex(
                name: "IX_worker_slots_import_id",
                table: "worker_slots",
                column: "import_id",
                unique: true);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "customers");

            migrationBuilder.DropTable(
                name: "import_errors");

            migrationBuilder.DropTable(
                name: "worker_slots");

            migrationBuilder.DropTable(
                name: "imports");
        }
    }
}
