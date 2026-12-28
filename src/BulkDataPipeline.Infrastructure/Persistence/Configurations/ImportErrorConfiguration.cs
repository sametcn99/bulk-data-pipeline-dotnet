using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace Pipeline;

internal sealed class ImportErrorConfiguration : IEntityTypeConfiguration<ImportError>
{
    public void Configure(EntityTypeBuilder<ImportError> e)
    {
        e.ToTable("import_errors", t =>
            t.HasCheckConstraint(
                "error_shape",
                "category IN ('invalid','duplicate') AND cardinality(reason_codes)>0 AND record_number BETWEEN 2 AND 1000001 AND line_number>=record_number"
            )
        );
        e.HasKey(x => new { x.ImportId, x.RecordNumber });
        e.Property(x => x.RejectedRecord).HasColumnType("jsonb");
        e.HasOne<Import>()
            .WithMany()
            .HasForeignKey(x => x.ImportId)
            .OnDelete(DeleteBehavior.Restrict);
    }
}
