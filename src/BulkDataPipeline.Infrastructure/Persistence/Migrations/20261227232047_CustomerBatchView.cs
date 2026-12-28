using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace BulkDataPipeline.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class CustomerBatchView : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                CREATE VIEW public.customer_batches AS
                SELECT NULL::uuid AS import_id, NULL::text[] AS customer_ids,
                       NULL::text[] AS first_names, NULL::text[] AS last_names,
                       NULL::text[] AS national_ids, NULL::text[] AS emails,
                       NULL::text[] AS phones, NULL::date[] AS birth_dates,
                       NULL::date[] AS created_dates WHERE FALSE;

                CREATE FUNCTION public.write_customer_batch() RETURNS trigger
                LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog AS $$
                DECLARE
                    n integer := cardinality(NEW.customer_ids);
                    written integer;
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
                    INSERT INTO public.customers
                        (import_id,customer_id,first_name,last_name,national_id,email,phone,birth_date,created_date)
                    SELECT NEW.import_id, b.*
                    FROM unnest(NEW.customer_ids, NEW.first_names, NEW.last_names, NEW.national_ids,
                                NEW.emails, NEW.phones, NEW.birth_dates, NEW.created_dates) AS b;
                    GET DIAGNOSTICS written = ROW_COUNT;
                    IF written <> n THEN
                        RAISE EXCEPTION 'Incomplete customer batch';
                    END IF;
                    RETURN NEW;
                END;
                $$;
                CREATE TRIGGER insert_customer_batch INSTEAD OF INSERT ON public.customer_batches
                    FOR EACH ROW EXECUTE FUNCTION public.write_customer_batch();
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                DROP VIEW public.customer_batches;
                DROP FUNCTION public.write_customer_batch();
                """);
        }
    }
}
