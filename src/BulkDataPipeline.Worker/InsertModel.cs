using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;

namespace Pipeline;

// The worker never consumes generated customer IDs. Existing PostgreSQL
// identity defaults still populate them. The API and migrations retain the
// normal primary key mapping. NationalId is required and unique in PostgreSQL.
public class InsertModel(ModelCustomizerDependencies dependencies)
    : RelationalModelCustomizer(dependencies)
{
    public override void Customize(ModelBuilder model, DbContext context)
    {
        base.Customize(model, context);
        var customers = model.Entity<Customer>();
        customers.HasKey(c => c.NationalId);
        customers.Ignore(c => c.Id);
    }
}

public sealed class SetBasedModel(ModelCustomizerDependencies dependencies)
    : InsertModel(dependencies)
{
    public override void Customize(ModelBuilder model, DbContext context)
    {
        base.Customize(model, context);
        CustomerBatchData.Configure(model);
        ImportErrorBatch.Configure(model);
    }
}
