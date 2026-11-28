// OWL 2 DL profile check for scripts/validate_ontology.py.
//
// Run in Java source-launch mode (JDK 11+) against the OWL API that ships inside
// owlready2's HermiT.jar, so no extra download is needed:
//
//   java -cp <owlready2>/hermit/HermiT.jar scripts/OwlProfileCheck.java merged.nt
//
// Exit 0: the ontology is in the OWL 2 DL profile.
// Exit 2: it is not; each violation is printed as "VIOLATION<TAB>description".
// Any other exit code: the check itself could not run.

import java.io.File;

import org.semanticweb.owlapi.apibinding.OWLManager;
import org.semanticweb.owlapi.model.OWLOntology;
import org.semanticweb.owlapi.model.OWLOntologyManager;
import org.semanticweb.owlapi.profiles.OWL2DLProfile;
import org.semanticweb.owlapi.profiles.OWLProfileReport;

public class OwlProfileCheck {
    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.err.println("usage: OwlProfileCheck <ontology file>");
            System.exit(64);
        }
        OWLOntologyManager manager = OWLManager.createOWLOntologyManager();
        OWLOntology ontology = manager.loadOntologyFromOntologyDocument(new File(args[0]));
        OWLProfileReport report = new OWL2DLProfile().checkOntology(ontology);
        for (Object violation : report.getViolations()) {
            System.out.println("VIOLATION\t" + String.valueOf(violation).replace('\n', ' '));
        }
        System.exit(report.isInProfile() ? 0 : 2);
    }
}
