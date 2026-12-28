using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace BulkDataPipeline.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class CustomerConflictView : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                CREATE VIEW public.customer_conflict_batches AS
                SELECT b.*, NULL::text[] AS conflicting_ids FROM public.customer_batches b;

                CREATE FUNCTION public.write_customer_conflict_batch() RETURNS trigger
                LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog AS $$
                DECLARE
                    n integer := cardinality(NEW.customer_ids);
                    inserted_ids text[];
                BEGIN
                    IF n IS NULL OR n NOT BETWEEN 1 AND 4000
                       OR cardinality(NEW.first_names) IS DISTINCT FROM n
                       OR cardinality(NEW.last_names) IS DISTINCT FROM n
                       OR cardinality(NEW.national_ids) IS DISTINCT FROM n
                       OR cardinality(NEW.emails) IS DISTINCT FROM n
                       OR cardinality(NEW.phones) IS DISTINCT FROM n
                       OR cardinality(NEW.birth_dates) IS DISTINCT FROM n
                       OR cardinality(NEW.created_dates) IS DISTINCT FROM n THEN
                        RAISE EXCEPTION 'Invalid customer batch dimensions';
                    END IF;

                    WITH inserted AS (
                        INSERT INTO public.customers
                            (import_id,customer_id,first_name,last_name,national_id,email,phone,birth_date,created_date)
                        SELECT NEW.import_id,b.*
                        FROM unnest(NEW.customer_ids,NEW.first_names,NEW.last_names,NEW.national_ids,
                                    NEW.emails,NEW.phones,NEW.birth_dates,NEW.created_dates)
                        AS b(customer_id,first_name,last_name,national_id,email,phone,birth_date,created_date)
                        ORDER BY b.national_id COLLATE "C"
                        ON CONFLICT (national_id) DO NOTHING
                        RETURNING national_id
                    )
                    SELECT COALESCE(array_agg(national_id),ARRAY[]::text[]) INTO inserted_ids FROM inserted;

                    NEW.conflicting_ids := ARRAY[]::text[];
                    IF cardinality(inserted_ids) <> n THEN
                        NEW.conflicting_ids := ARRAY(
                            SELECT unnest(NEW.national_ids) EXCEPT SELECT unnest(inserted_ids)
                        );
                        -- Do not count a malformed or suppressed insert as a duplicate.
                        -- This separate statement sees concurrent commits at READ COMMITTED.
                        IF cardinality(inserted_ids) + cardinality(NEW.conflicting_ids) <> n
                           OR (SELECT count(*) FROM public.customers
                               WHERE national_id = ANY(NEW.conflicting_ids)) <> cardinality(NEW.conflicting_ids) THEN
                            RAISE EXCEPTION 'Unreconciled customer batch';
                        END IF;
                    END IF;
                    RETURN NEW;
                END;
                $$;

                CREATE TRIGGER insert_customer_conflict_batch
                    INSTEAD OF INSERT ON public.customer_conflict_batches
                    FOR EACH ROW EXECUTE FUNCTION public.write_customer_conflict_batch();
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                DROP VIEW public.customer_conflict_batches;
                DROP FUNCTION public.write_customer_conflict_batch();
                """);
        }
    }
}
