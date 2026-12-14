// Object functions used by the Workshop app and AIP Logic.
import { Function, Integer, Double } from "@foundry/functions-api";
import { DrugProduct, HospitalStock } from "@foundry/ontology-api";

export class MedGuardImpactFunctions {
    // Value of the stock held for this drug: units on hand times unit cost, over all sites.
    @Function()
    public async calculateQuarantineFinancialImpact(drug: DrugProduct): Promise<Double> {
        // follow the link from the drug to its stock rows (defined in the Ontology)
        const sites: HospitalStock[] = await drug.hospitalStock.allAsync();
        // a missing value counts as 0
        return sites.reduce((acc, s) => acc + (s.unitsOnHand ?? 0) * (s.unitCostUsd ?? 0), 0);
    }

    // Number of sites with fewer days of supply than the threshold. The default of 14 days
    // matches LOW_SUPPLY_DAYS in config.py.
    @Function()
    public async countLowSupplySites(
        drug: DrugProduct,
        thresholdDays: Integer = 14
    ): Promise<Integer> {
        const sites: HospitalStock[] = await drug.hospitalStock.allAsync();
        // a site without a value counts as well supplied
        return sites.filter(s => (s.daysOfSupply ?? 999999) < thresholdDays).length;
    }
}
