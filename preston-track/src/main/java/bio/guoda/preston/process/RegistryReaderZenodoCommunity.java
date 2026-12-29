package bio.guoda.preston.process;

import bio.guoda.preston.RefNodeFactory;
import bio.guoda.preston.store.BlobStoreReadOnly;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.rdf.api.IRI;
import org.apache.commons.rdf.api.Quad;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static bio.guoda.preston.RefNodeConstants.ALTERNATE_OF;
import static bio.guoda.preston.RefNodeConstants.HAD_MEMBER;
import static bio.guoda.preston.RefNodeConstants.HAS_VERSION;
import static bio.guoda.preston.RefNodeFactory.getVersion;
import static bio.guoda.preston.RefNodeFactory.getVersionSource;

public class RegistryReaderZenodoCommunity extends ProcessorReadOnly {
    public static final Pattern URL_PATTERN_ZENODO_COMMUNITY = Pattern.compile("http[s]{0,1}://(www\\.){0,1}(zenodo\\.org/(api/){0,1}communities/)(?<communityName>[^/]+)$");
    public static final Pattern URL_PATTERN_ZENODO_COMMUNITY_API = Pattern.compile("https://(www\\.){0,1}zenodo\\.org/api/communities/(?<communityName>[^/]+)/records(/.*){0,1}([?].*){0,1}");
    private static final Logger LOG = LoggerFactory.getLogger(RegistryReaderZenodoCommunity.class);

    public RegistryReaderZenodoCommunity(BlobStoreReadOnly blobStoreReadOnly, StatementsListener listener) {
        super(blobStoreReadOnly, listener);
    }

    @Override
    public void on(Quad statement) {
        if (RefNodeFactory.hasVersionAvailable(statement)) {
            String sourceIri = getVersionSource(statement).getIRIString();
            Matcher matcher = URL_PATTERN_ZENODO_COMMUNITY.matcher(sourceIri);
            if (matcher.matches()) {
                requestGroupMetadata(sourceIri, this);
            }
            Matcher matcher1 = URL_PATTERN_ZENODO_COMMUNITY_API.matcher(sourceIri);
            if (matcher1.matches()) {
                try {
                    emitRequestForAdditionalRecordsIfNeeded(sourceIri, get((IRI) getVersion(statement)), this);
                } catch (IOException e) {
                    LOG.warn("failed to handle [" + statement + "]", e);
                }
            }

        }
    }

    public static void requestGroupMetadata(String url, StatementEmitter statementEmitter) {
        String communityName = getCommunityName(url);
        if (StringUtils.isNotBlank(communityName)) {
            String zenodoCommunityRecordsRequest = "https://zenodo.org/api/communities/" + communityName + "/records";
            statementEmitter.emit(RefNodeFactory.toStatement(
                    RefNodeFactory.toIRI(zenodoCommunityRecordsRequest),
                    ALTERNATE_OF,
                    RefNodeFactory.toIRI(url)
            ));
            statementEmitter.emit(RefNodeFactory.toStatement(
                    RefNodeFactory.toIRI(zenodoCommunityRecordsRequest),
                    HAS_VERSION,
                    RefNodeFactory.toBlank()
            ));

        }
    }

    public static String getCommunityName(String urlStringCandidate) {
        Matcher matcher = URL_PATTERN_ZENODO_COMMUNITY
                .matcher(urlStringCandidate);
        return matcher.matches()
                ? matcher.group("communityName")
                : null;
    }

    public static void emitRequestForAdditionalRecordsIfNeeded(String sourceIri, InputStream is, StatementEmitter emitter) throws IOException {
        IRI sourceIRI = RefNodeFactory.toIRI(sourceIri);
        JsonNode jsonNode = new ObjectMapper().readTree(is);
        IRI selfIRI = RefNodeFactory.toIRI(jsonNode.at("/links/self").asText());
        if (!StringUtils.equals(sourceIRI.getIRIString(), selfIRI.getIRIString())) {
            emitter.emit(RefNodeFactory.toStatement(sourceIRI, HAD_MEMBER, selfIRI));

        }
        JsonNode hits = jsonNode.at("/hits/hits");
        for (JsonNode hit : hits) {
            JsonNode doiUrl = hit.at("/doi_url");
            if (!doiUrl.isMissingNode()) {
                IRI doiIRI = RefNodeFactory.toIRI(doiUrl.asText());
                emitter.emit(RefNodeFactory.toStatement(selfIRI, HAD_MEMBER, doiIRI));
                JsonNode files = hit.at("/files");
                for (JsonNode file : files) {
                    JsonNode checksum = file.at("/checksum");
                    JsonNode downloadUrl = file.at("/links/self");
                    if (!checksum.isMissingNode() && !downloadUrl.isMissingNode()) {
                        IRI iri = RefNodeFactory.toIRI(downloadUrl.asText());
                        emitter.emit(RefNodeFactory.toStatement(doiIRI, HAD_MEMBER, iri));
                        emitter.emit(RefNodeFactory.toStatement(iri, HAS_VERSION, RefNodeFactory.toIRI("hash://md5/" + checksum.asText().substring(4))));
                    }
                }
            }
        }

        JsonNode nextUrl = jsonNode.at("/links/next");

        if (!nextUrl.isMissingNode() && StringUtils.isNoneBlank(nextUrl.asText())) {
            IRI nextIRI = RefNodeFactory.toIRI(nextUrl.asText());
            emitter.emit(RefNodeFactory.toStatement(
                    sourceIRI,
                    HAD_MEMBER,
                    nextIRI));
            emitter.emit(RefNodeFactory.toStatement(
                    nextIRI,
                    HAS_VERSION,
                    RefNodeFactory.toBlank()));
        }
    }

}
