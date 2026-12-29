package bio.guoda.preston.process;

import bio.guoda.preston.RefNodeFactory;
import bio.guoda.preston.store.BlobStoreReadOnly;
import org.apache.commons.rdf.api.IRI;
import org.apache.commons.rdf.api.Quad;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.startsWith;
import static org.hamcrest.core.Is.is;
import static org.junit.Assert.fail;

public class RegistryReaderZenodoCommunityTest {

    @Test
    public void on() {
        List<Quad> statements = new ArrayList<>();
        RegistryReaderZenodoCommunity registerReader = new RegistryReaderZenodoCommunity(new BlobStoreReadOnly() {
            @Override
            public InputStream get(IRI uri) throws IOException {
                return null;
            }
        }, new StatementsListenerAdapter() {
            @Override
            public void on(Quad statement) {
                statements.add(statement);
            }
        });

        registerReader.on(RefNodeFactory.toStatement(
                RefNodeFactory.toIRI("https://zenodo.org/communities/traitbank"),
                RefNodeFactory.toIRI("http://purl.org/pav/hasVersion"),
                RefNodeFactory.toIRI("hash://sha256/8a48d091d0637aefe86d837918f5fa569d8dfd14cb1c7e042c327064c81a8149"))
        );

        assertThat(statements.size(), is(2));

        assertThat(statements.get(0).toString(), is("<https://zenodo.org/api/communities/traitbank/records> <http://www.w3.org/ns/prov#alternateOf> <https://zenodo.org/communities/traitbank> ."));
        assertThat(statements.get(1).toString(), startsWith("<https://zenodo.org/api/communities/traitbank/records> <http://purl.org/pav/hasVersion> _"));
    }

    @Test
    public void onCommunityList() {
        List<Quad> statements = new ArrayList<>();
        ProcessorReadOnly registerReader = new RegistryReaderZenodoCommunity(new BlobStoreReadOnly() {
            @Override
            public InputStream get(IRI uri) throws IOException {
                if (!uri.getIRIString().equals("foo://bar")) {
                    fail("unexpected uri [" + uri.getIRIString() + "] was requested");
                }
                return getClass().getResourceAsStream("zenodo-community-response.json");
            }
        }, new StatementsListenerAdapter() {
            @Override
            public void on(Quad statement) {
                statements.add(statement);
            }
        });

        registerReader.on(RefNodeFactory.toStatement(
                RefNodeFactory.toIRI("https://zenodo.org/api/communities/traitbank"),
                RefNodeFactory.toIRI("http://purl.org/pav/hasVersion"),
                RefNodeFactory.toIRI("foo://bar"))
        );

        assertThat(statements.size(), is(2));

        assertThat(statements.get(0).toString(), is("<https://zenodo.org/api/communities/traitbank/records> <http://www.w3.org/ns/prov#alternateOf> <https://zenodo.org/api/communities/traitbank> ."));
        assertThat(statements.get(1).toString(), startsWith("<https://zenodo.org/api/communities/traitbank/records> <http://purl.org/pav/hasVersion> _"));
    }

    @Test
    public void onCommunityRecordsFirstPage() {
        List<Quad> statements = new ArrayList<>();
        RegistryReaderZenodoCommunity registerReader = new RegistryReaderZenodoCommunity(new BlobStoreReadOnly() {
            @Override
            public InputStream get(IRI uri) throws IOException {
                if (!uri.getIRIString().equals("foo://bar")) {
                    fail("unexpected uri [" + uri.getIRIString() + "] was requested");
                }
                return getClass().getResourceAsStream("zenodo-community-records-first-page.json");
            }
        }, new StatementsListenerAdapter() {
            @Override
            public void on(Quad statement) {
                statements.add(statement);
            }
        });

        registerReader.on(RefNodeFactory.toStatement(
                RefNodeFactory.toIRI("https://zenodo.org/api/communities/traitbank/records"),
                RefNodeFactory.toIRI("http://purl.org/pav/hasVersion"),
                RefNodeFactory.toIRI("foo://bar"))
        );

        assertThat(statements.size(), is(6));

        assertThat(statements.get(0).toString(), is("<https://zenodo.org/api/communities/traitbank/records> <http://www.w3.org/ns/prov#hadMember> <https://zenodo.org/api/communities/traitbank/records?page=1&size=1&sort=newest> ."));
        assertThat(statements.get(1).toString(), is("<https://zenodo.org/api/communities/traitbank/records?page=1&size=1&sort=newest> <http://www.w3.org/ns/prov#hadMember> <https://doi.org/10.5281/zenodo.24702955> ."));
        assertThat(statements.get(2).toString(), is("<https://doi.org/10.5281/zenodo.24702955> <http://www.w3.org/ns/prov#hadMember> <https://zenodo.org/api/records/24702955/files/sources.tsv/content> ."));
        assertThat(statements.get(3).toString(), is("<https://zenodo.org/api/records/24702955/files/sources.tsv/content> <http://purl.org/pav/hasVersion> <hash://md5/f37ef35e8038bca8e77cb2653092135e> ."));
        assertThat(statements.get(4).toString(), is("<https://zenodo.org/api/communities/traitbank/records> <http://www.w3.org/ns/prov#hadMember> <https://zenodo.org/api/communities/traitbank/records?page=2&size=1&sort=newest> ."));
        assertThat(statements.get(5).toString(), startsWith("<https://zenodo.org/api/communities/traitbank/records?page=2&size=1&sort=newest> <http://purl.org/pav/hasVersion> _"));
    }

    @Test
    public void onCommunityRecordsSecondPage() {
        List<Quad> statements = new ArrayList<>();
        ProcessorReadOnly registerReader = new RegistryReaderZenodoCommunity(new BlobStoreReadOnly() {
            @Override
            public InputStream get(IRI uri) throws IOException {
                if (!uri.getIRIString().equals("foo://page2")) {
                    fail("unexpected uri [" + uri.getIRIString() + "] was requested");
                }
                return getClass().getResourceAsStream("zenodo-community-records-second-page.json");
            }
        }, new StatementsListenerAdapter() {
            @Override
            public void on(Quad statement) {
                statements.add(statement);
            }
        });

        registerReader.on(RefNodeFactory.toStatement(
                RefNodeFactory.toIRI("https://zenodo.org/api/communities/traitbank/records?page=2&size=25&sort=newest"),
                RefNodeFactory.toIRI("http://purl.org/pav/hasVersion"),
                RefNodeFactory.toIRI("foo://page2"))
        );

        assertThat(statements.size(), is(8));

        assertThat(statements.get(0).toString(), is("<https://zenodo.org/api/communities/traitbank/records?page=2&size=25&sort=newest> <http://www.w3.org/ns/prov#hadMember> <https://doi.org/10.5281/zenodo.24511996> ."));
        assertThat(statements.get(1).toString(), is("<https://doi.org/10.5281/zenodo.24511996> <http://www.w3.org/ns/prov#hadMember> <https://zenodo.org/api/records/24511996/files/taxon.tsv/content> ."));
        assertThat(statements.get(2).toString(), is("<https://zenodo.org/api/records/24511996/files/taxon.tsv/content> <http://purl.org/pav/hasVersion> <hash://md5/8a4a702ebda4b07709c5855ed9668d95> ."));
        assertThat(statements.get(3).toString(), is("<https://doi.org/10.5281/zenodo.24511996> <http://www.w3.org/ns/prov#hadMember> <https://zenodo.org/api/records/24511996/files/traits.tsv/content> ."));
        assertThat(statements.get(4).toString(), is("<https://zenodo.org/api/records/24511996/files/traits.tsv/content> <http://purl.org/pav/hasVersion> <hash://md5/4ef8f1d06f38c21ade227ecdc35e5a17> ."));
        assertThat(statements.get(statements.size() - 1).toString(),
                is("<https://zenodo.org/api/records/24502812/files/tbHierarchyV092.tsv/content> <http://purl.org/pav/hasVersion> <hash://md5/fc7be1d57cb7dff37bc1673ed6cd91f4> .")
        );
    }

}