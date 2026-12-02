const expect = require("expect.js");
const nock = require("nock").default;

const Sockudo = require("../../../dist/sockudo");
const sinon = require("sinon");

describe("Sockudo", function () {
  let sockudo;

  beforeEach(function () {
    sockudo = new Sockudo({ appId: 1234, key: "f00d", secret: "tofu" });
    nock.disableNetConnect();
  });

  afterEach(function () {
    nock.cleanAll();
    nock.enableNetConnect();
  });

  describe("#terminateUserConnections", function () {
    it("should throw an error if user id is empty", function () {
      expect(function () {
        sockudo.terminateUserConnections("");
      }).to.throwError(function (e) {
        expect(e).to.be.an(Error);
        expect(e.message).to.equal("Invalid user id: ''");
      });
    });

    it("should throw an error if user id is not a string", function () {
      expect(function () {
        sockudo.terminateUserConnections(123);
      }).to.throwError(function (e) {
        expect(e).to.be.an(Error);
        expect(e.message).to.equal("Invalid user id: '123'");
      });
    });
  });

  it("should call /terminate_connections endpoint", function (done) {
    sinon.stub(sockudo, "post");
    sockudo.appId = 1234;
    const userId = "testUserId";

    sockudo.terminateUserConnections(userId);

    expect(sockudo.post.called).to.be(true);
    expect(sockudo.post.getCall(0).args[0]).eql({
      path: `/users/${userId}/terminate_connections`,
      body: {},
    });
    sockudo.post.restore();
    done();
  });

  describe("#terminateChannelConnections", function () {
    it("should throw an error if the channel name is invalid", function () {
      expect(function () {
        sockudo.terminateChannelConnections("bad channel");
      }).to.throwError(function (e) {
        expect(e).to.be.an(Error);
        expect(e.message).to.equal("Invalid channel name: 'bad channel'");
      });
    });

    it("should call the channel /terminate_connections endpoint", function () {
      sinon.stub(sockudo, "post");

      sockudo.terminateChannelConnections("private-room");

      expect(sockudo.post.called).to.be(true);
      expect(sockudo.post.getCall(0).args[0]).eql({
        path: "/channels/private-room/terminate_connections",
        body: {},
      });
      sockudo.post.restore();
    });

    it("should POST an empty body and resolve to the response", function (done) {
      nock("http://localhost")
        .filteringPath(function (path) {
          return path
            .replace(/auth_timestamp=[0-9]+/, "auth_timestamp=X")
            .replace(/auth_signature=[0-9a-f]{64}/, "auth_signature=Y");
        })
        .post(
          "/apps/1234/channels/private-room/terminate_connections?auth_key=f00d&auth_timestamp=X&auth_version=1.0&body_md5=99914b932bd37a50b983c5e7c90ae93b&auth_signature=Y",
          {},
        )
        .reply(200, { ok: true, closed_connections: 3 });

      sockudo
        .terminateChannelConnections("private-room")
        .then((response) => response.json())
        .then((body) => {
          expect(body).to.eql({ ok: true, closed_connections: 3 });
          done();
        })
        .catch(done);
    });
  });
});
