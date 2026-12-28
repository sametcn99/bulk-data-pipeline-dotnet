using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace Pipeline;

internal sealed class CustomerConfiguration : IEntityTypeConfiguration<Customer>
{
    public void Configure(EntityTypeBuilder<Customer> c)
    {
        c.ToTable("customers", t =>
            t.HasCheckConstraint(
                "customer_format",
                "national_id ~ '^[1-9][0-9]{10}$' AND phone ~ '^[+][0-9]{8,15}$' AND birth_date<=created_date AND birth_date>=DATE '0001-01-01' AND created_date<=DATE '9999-12-31' AND length(email)<=254 AND first_name<>'' AND last_name<>'' AND customer_id<>''"
            )
        );
        c.HasIndex(x => x.NationalId).IsUnique();
        c.HasOne<Import>()
            .WithMany()
            .HasForeignKey(x => x.ImportId)
            .OnDelete(DeleteBehavior.Restrict);
    }
}
