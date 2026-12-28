using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace BulkDataPipeline.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class ImportErrorBatchView : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                CREATE VIEW public.import_error_batches AS
                SELECT NULL::uuid AS import_id, NULL::integer[] AS record_numbers,
                       NULL::integer[] AS line_numbers, NULL::text[] AS categories,
                       NULL::text[] AS reason_sets, NULL::text[] AS rejected_records
                WHERE FALSE;

                CREATE FUNCTION public.write_import_error_batch() RETURNS trigger
                LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog AS $$
                DECLARE
                    n integer := cardinality(NEW.record_numbers);
                    written integer;
                BEGIN
                    IF n IS NULL OR n NOT BETWEEN 1 AND 4000
                       OR cardinality(NEW.line_numbers) IS DISTINCT FROM n
                       OR cardinality(NEW.categories) IS DISTINCT FROM n
                       OR cardinality(NEW.reason_sets) IS DISTINCT FROM n
                       OR cardinality(NEW.rejected_records) IS DISTINCT FROM n THEN
                        RAISE EXCEPTION 'Invalid import error batch dimensions';
                    END IF;
                    INSERT INTO public.import_errors
                        (import_id, record_number, line_number, category, reason_codes, rejected_record)
                    SELECT NEW.import_id, e.record_no, e.line_no, e.category,
                           string_to_array(e.reasons, ','), e.rejected::jsonb
                    FROM unnest(NEW.record_numbers, NEW.line_numbers, NEW.categories,
                                NEW.reason_sets, NEW.rejected_records)
                         AS e(record_no, line_no, category, reasons, rejected);
                    GET DIAGNOSTICS written = ROW_COUNT;
                    IF written <> n THEN
                        RAISE EXCEPTION 'Incomplete import error batch';
                    END IF;
                    RETURN NEW;
                END;
                $$;

                CREATE TRIGGER insert_import_error_batch
                    INSTEAD OF INSERT ON public.import_error_batches
                    FOR EACH ROW EXECUTE FUNCTION public.write_import_error_batch();
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                DROP VIEW public.import_error_batches;
                DROP FUNCTION public.write_import_error_batch();
                """);
        }
    }
}
