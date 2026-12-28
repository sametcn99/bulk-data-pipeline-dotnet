using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace Pipeline;

internal sealed class ImportConfiguration : IEntityTypeConfiguration<Import>
{
    public void Configure(EntityTypeBuilder<Import> i)
    {
        i.ToTable("imports", t =>
        {
            t.HasCheckConstraint(
                "balance",
                "processed_records BETWEEN 0 AND 1000000 AND processed_records = successful_records + invalid_records + duplicate_records AND least(successful_records,invalid_records,duplicate_records)>=0 AND last_record_number=processed_records+1 AND (total_records IS NULL OR total_records=processed_records)"
            );
            t.HasCheckConstraint(
                "workflow",
                "status IN ('pending','processing','failed','completed','partially_completed') AND (status='failed')=(failure_code IS NOT NULL) AND (finished_at IS NULL)=(status IN ('pending','processing')) AND (started_at IS NULL)=(active_attempt=0) AND active_attempt BETWEEN 0 AND 3 AND (status <> 'completed' OR (successful_records=processed_records AND processed_records>0)) AND (status <> 'partially_completed' OR (successful_records>0 AND successful_records<processed_records))"
            );
            t.HasCheckConstraint(
                "source_file",
                "storage_key=id::text || '.csv' AND file_size_bytes BETWEEN 1 AND 536870912"
            );
        });
        i.HasIndex(x => new { x.UploadedAt, x.Id });
        i.HasIndex(x => new { x.Status, x.NextAttemptAt });
        i.Property(x => x.UploadedAt).HasDefaultValueSql("clock_timestamp()");
        i.Property(x => x.ResumeState).HasColumnType("jsonb");
        i.Property(x => x.Version).IsConcurrencyToken();
    }
}
