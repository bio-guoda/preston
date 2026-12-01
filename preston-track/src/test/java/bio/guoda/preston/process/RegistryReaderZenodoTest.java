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

public class RegistryReaderZenodoTest {

    @Test
    public void on() {
        List<Quad> statements = new ArrayList<>();
        RegistryReaderZenodo registerReader = new RegistryReaderZenodo(new BlobStoreReadOnly() {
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

        assertThat(statements.get(0).toString(), is("<https://zenodo.org/api/community/traitbank/records> <http://www.w3.org/ns/prov#alternateOf> <https://zenodo.org/communities/traitbank> ."));
        assertThat(statements.get(1).toString(), startsWith("<https://zenodo.org/api/community/traitbank/records> <http://purl.org/pav/hasVersion> _"));
    }

    @Test
    public void onCommunityList() {
        List<Quad> statements = new ArrayList<>();
        RegistryReaderZenodo registerReader = new RegistryReaderZenodo(new BlobStoreReadOnly() {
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

        assertThat(statements.get(0).toString(), is("<https://zenodo.org/api/community/traitbank/records> <http://www.w3.org/ns/prov#alternateOf> <https://zenodo.org/api/communities/traitbank> ."));
        assertThat(statements.get(1).toString(), startsWith("<https://zenodo.org/api/community/traitbank/records> <http://purl.org/pav/hasVersion> _"));
    }

    @Test
    public void onCommunityRecordsPaging() {
        List<Quad> statements = new ArrayList<>();
        RegistryReaderZenodo registerReader = new RegistryReaderZenodo(new BlobStoreReadOnly() {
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

        assertThat(statements.size(), is(2));

        assertThat(statements.get(0).toString(), is("<https://zenodo.org/api/communities/traitbank/records> <http://www.w3.org/ns/prov#hadMember> <https://zenodo.org/api/communities/traitbank/records?page=2&size=1&sort=newest> ."));
        assertThat(statements.get(1).toString(), startsWith("<https://zenodo.org/api/communities/traitbank/records?page=2&size=1&sort=newest> <http://purl.org/pav/hasVersion> _"));
    }

}