using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace Pipeline;

internal sealed class WorkerSlotConfiguration : IEntityTypeConfiguration<WorkerSlot>
{
    public void Configure(EntityTypeBuilder<WorkerSlot> s)
    {
        s.ToTable("worker_slots", t =>
            t.HasCheckConstraint(
                "valid_slot",
                "id IN (1,2) AND (import_id IS NULL)=(token IS NULL) AND (expires IS NULL)=(token IS NULL)"
            )
        );
        s.Property(x => x.Id).ValueGeneratedNever();
        s.Property(x => x.Version).IsConcurrencyToken();
        s.HasData(new WorkerSlot { Id = 1 }, new WorkerSlot { Id = 2 });
        s.HasOne<Import>()
            .WithOne()
            .HasForeignKey<WorkerSlot>(x => x.ImportId)
            .OnDelete(DeleteBehavior.Restrict);
    }
}
